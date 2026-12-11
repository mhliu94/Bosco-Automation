"""Native BSL client, adapted to the common execution model."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo
import hashlib
import json
import logging
import time
import threading
from functools import wraps

def serialized(method):
    @wraps(method)
    def call(self, *args, **kwargs):
        with self._connection_lock:
            return method(self, *args, **kwargs)
    return call

from .protocol import (Connection, ApiResult, ApiError, SessionError,
                       AuthenticationRequired, TransportError, SessionRenewalDeferred)
from .storage import save_session
from .mapping import order, position, numeric, broker_time
from .market import market_session

def load_session(path):
    try:
        state=json.loads(Path(path).read_text('utf-8-sig'))
    except (OSError,ValueError): raise SessionError('Cannot read the private BSL credentials file.') from None
    required=('host','port','rsa_modulus','user_id','account_number','session',
              'internet_session','internet_expiry_time','device_name','device_code','app_version','account_id')
    if not isinstance(state,dict) or any(not state.get(k) for k in required):
        raise SessionError('BSL credentials are incomplete; export the active account again.')
    if state.get('schema_version')!=1: raise SessionError('Unsupported credentials schema.')
    return state

def currency_cash(row):
    if row['ccy_code'] != 'USD':
        return numeric(row['balance'], 'cash balance')
    # The USD row is native cash. The separate cash endpoint translates all currencies.
    cash = numeric(row['cash'], 'USD trade-date cash')
    limit = numeric(row['max_buy'], 'US market buy limit')
    # Cap the broker's buying limit at cash principal, including today's trades.
    # Apply holds to gross principal only, never subtract them from the net buy limit.
    frozen = max(numeric(row['sum_frozen_bal'], 'USD frozen total'),
                 numeric(row['frozen_bal'], 'USD frozen balance'))
    if frozen < 0:
        raise ValueError('Invalid USD frozen cash.')
    if frozen:
        gross = numeric(row['balance'], 'USD ledger balance') + numeric(row['today_trade_net_amt'], 'USD net trades')
        cash = min(cash, gross - frozen)
    return min(cash, limit)


def cancel_ticket_identity(row):
    return {k:row[k] for k in ('id','counter_id','submitted_at','action','quantity','price','order_type')}


def still_working_after_cancel(row, identity):
    native = row.get('native', {})
    return (identity == cancel_ticket_identity(row)
            and row['status'] in ('NewStatus','PartialFilledStatus')
            and native.get('order_status') in ('1','2')
            and native.get('cr_action_code') == ''
            and numeric(native.get('outstanding_qty'), 'outstanding quantity') > 0)


class ApiClient:
    def __init__(self, settings, *, connection_factory=Connection):
        from .order_batch import OrderBatch
        self._order_batch=OrderBatch()
        self.share_order_reads=False
        self._connection_lock=threading.RLock()
        self._last_renewal_attempt=float("-inf")
        self._retry_not_before=0.0
        self.settings=settings
        self.state=load_session(settings.session_path)
        if self.state['account_id']!=settings.require('bosco.accountId'):
            raise SessionError('Credential account differs from the configured Kafka account.')
        if self.state.get('account_num_id')!=settings.get('bosco.accountNumId'):
            raise SessionError('Credential numeric account differs from the configured Kafka account.')
        self.connection=connection_factory(self.state,
            timeout=float(settings.get('api.requestTimeoutSeconds',15)),
            max_bytes=int(settings.get('api.maxResponseBytes',4194304)))
        self.raw_orders={}
        self.closed=False

    @classmethod
    def from_settings(cls, settings, **kwargs): return cls(settings,**kwargs)

    def close(self): self.connection.close()

    def account_context(self):
        return {'aaid':self.state['user_id'], 'org_id':'HMS','account_channel':self.state['account_number']}

    def _ensure(self):
        remaining=self._retry_not_before-time.monotonic()
        if remaining>0:raise SessionRenewalDeferred(remaining)
        if self.connection.socket is None:
            latest=load_session(self.settings.session_path)
            if any(latest.get(k)!=self.state.get(k) for k in ('user_id','account_number','account_id','account_num_id')):
                raise SessionError('Credentials changed account; restart with the correct account state directory.')
            self.state=latest
            self.connection.credentials=latest
            self.connection.connect()

    def _renew_read_session(self):
        # Only reads/pre-dispatch authentication may use this. A dispatched
        # financial request is never replayed after a lost or rejected response.
        from .lock import OperationLock
        from .enrollment import read_passwords
        password_file=self.settings.get('api.passwordFile')
        os_version=self.settings.get('api.deviceOsVersion')
        if not password_file or not os_version:
            raise AuthenticationRequired('Session renewal needs private login configuration.')
        remaining=60-(time.monotonic()-self._last_renewal_attempt)
        if remaining>0:
            self._retry_not_before=time.monotonic()+remaining
            raise SessionRenewalDeferred(remaining)
        self._last_renewal_attempt=time.monotonic()
        with OperationLock(self.settings.work_dir/'api/session-renewal.lock',30):
            latest=load_session(self.settings.session_path)
            if any(latest.get(k)!=self.state.get(k) for k in ('user_id','account_number','account_id','account_num_id')):
                raise SessionError('Credential account changed during renewal.')
            changed=latest.get('session')!=self.state.get('session')
            self.state=latest;self.connection.credentials=latest
            if changed:
                # A concurrent renewal may have saved a session the broker has
                # since revoked. Give it one reconnect, then use this same
                # locked renewal attempt for the normal account login.
                try:
                    self.connection.connect()
                    return
                except AuthenticationRequired:
                    self.connection.close()
            password=read_passwords(self.settings.resolve_path(password_file)).get('account_password')
            if not password:raise AuthenticationRequired('Private account password is unavailable.')
            self.connection.connect(reconnect=False)
            response=self.connection.request('login',
                {'password':password,'terminal_type':'ANDROID','encoding':'UTF8','client_version':latest['app_version']},
                {'app_version':'normal','new_version':'1','os_version':str(os_version),'org':'HMS',
                 'device_name':latest['device_name'],'device_code':latest['device_code']})
            if response.findtext('user_id')!=latest['user_id'] or response.findtext('default_account')!=latest['account_number']:
                raise AuthenticationRequired('Login returned a different account; renewal rejected.')
            renewed={k:response.findtext(k) for k in ('session','internet_session','internet_expiry_time')}
            if not all(renewed.values()):raise AuthenticationRequired('Login requires additional verification.')
            latest.update(renewed)
            latest.pop('trade_session',None);latest.pop('trade_expiry_time',None)
            save_session(self.settings.session_path,latest)
            self.state=latest;self.connection.credentials=latest

    @serialized
    def _request(self, tag, fields=None, extra=None, attributes=None):
        try:
            self._ensure()
            result=self.connection.request(tag,fields,extra,attributes)
        except AuthenticationRequired:
            self.connection.close()
            self._renew_read_session()
            try:
                result=self.connection.request(tag,fields,extra,attributes)
            except AuthenticationRequired:
                self.connection.close()
                self._retry_not_before=max(time.monotonic()+1,self._last_renewal_attempt+60)
                raise SessionRenewalDeferred(self._retry_not_before-time.monotonic()) from None
        self._retry_not_before=0.0
        # Remove a stale failure marker only after a broker-verified read.
        (self.settings.work_dir/'api/authentication.json').unlink(missing_ok=True)
        return result

    def _rows(self, tag, fields=None, extra=None):
        result=[]
        seen=set()
        total=None
        cursor=''
        size=int(self.settings.get('api.pageSize',100))
        for page in range(int(self.settings.get('api.maxOrderPages',100))):
            root=self._request(tag,fields,extra,{'begin':str(len(result)),'count':str(size),'str_begin':cursor})
            records=root.find('records')
            if records is None: raise ValueError('Broker omitted the records container.')
            rows=[dict(row.attrib) for row in records if row.tag=='row']
            # Never page through unrelated historical tickets if the broker
            # ignores the exact order_id supplied with a detail lookup.
            if tag == 'history_order' and extra and extra.get('order_id'):
                matches = [row for row in rows if row.get('order_id') == extra['order_id']]
                if len(matches) > 1:
                    raise ValueError('Broker returned duplicate exact order IDs.')
                return matches
            try: expected=int(root.attrib['all_count'])
            except (KeyError,ValueError): raise ValueError('Broker omitted the complete record count.') from None
            if expected<0 or (total is not None and total!=expected):
                raise ValueError('Broker records changed during pagination; retry the read.')
            total=expected
            for row in rows:
                key=row.get('order_id') or json.dumps(row,sort_keys=True)
                if key in seen: raise ValueError('Broker repeated a page; refusing a partial snapshot.')
                seen.add(key)
                result.append(row)
            if len(result)==total: return result
            if len(result)>total or not rows: raise ValueError('Broker returned an incomplete list.')
            next_cursor=root.get('str_begin','')
            if next_cursor and next_cursor==cursor: raise ValueError('Broker cursor did not advance.')
            cursor=next_cursor
        raise ValueError('Broker pagination exceeded its configured limit.')

    def _orders(self, *, history=False, identifier=None, fresh=False):
        if history or not self.share_order_reads:
            return self._fetch_orders(history=history,identifier=identifier)
        return self._order_batch.read(self._fetch_orders,fresh=fresh)

    def _fetch_orders(self, *, history=False, identifier=None):
        fields={'market_code':'','order_type':''}
        extra={}
        tag='today_order'
        if history:
            tag='history_order'
            now=datetime.now(ZoneInfo('Asia/Hong_Kong'))
            fields.update(begin_date=(now-timedelta(days=30)).strftime('%Y/%m/%d'),end_date=now.strftime('%Y/%m/%d'))
            if identifier: extra['order_id']=identifier
        rows=self._rows(tag,fields,extra)
        for row in rows:
            if row.get('order_id'): self.raw_orders[row['order_id']]=row
        normalized = [order(row,self.account_context(),self.settings.get('api.brokerTimezone','Asia/Hong_Kong')) for row in rows]
        for ticket in normalized:
            native = ticket['native']
            total = native.get('total_fee') if native.get('total_fee') is not None else native.get('total_fees')
            if total in (None, '') or numeric(ticket['executed_qty'], 'executed quantity') <= 0:
                continue
            # Share only exact broker totals with the reporting process. Use
            # the trading worker's existing connection for the order read.
            receipt = {k:ticket[k] for k in ('id','submitted_at','executed_qty','counter_id')}
            receipt.update(total_fees=str(total), currency=native.get('fee_currency') or native.get('ccy'))
            directory = self.settings.work_dir / 'api' / 'fee-receipts'
            name = hashlib.sha256(ticket['id'].encode()).hexdigest()+'.json'
            try:
                directory.mkdir(mode=0o700,parents=True,exist_ok=True)
                path = directory/name
                if not path.exists() or json.loads(path.read_text()) != receipt:
                    save_session(path, receipt)
            except (OSError, ValueError):
                logging.getLogger('bosco').warning('Could not persist broker fee receipt for %s',ticket['id'])
        return normalized

    def read(self, endpoint, params=None):
        params=params or {}
        context=self.account_context()
        if endpoint=='positions':
            rows=self._rows('holding_stock',{'market_code':''},{'force_data_fetch':'Y'})
            positions=[position(r,self.settings.get('api.positionCost','diluted')) for r in rows]
            data={'account_channel':context['account_channel'],'account':{'account_no':self.state['account_number']},
                  'stockhold':{'holdings':[p for p in positions if p is not None]}}
        elif endpoint=='cash':
            # `cash` returns whole-account totals translated into each display
            # currency. `currency` is the actual per-currency cash ledger.
            rows=self._rows('currency',{'market_code':''},{'force_data_fetch':'Y'})
            data={'account_channel':context['account_channel'],'account_no':self.state['account_number'],
                  'cash_balance':[{'currency':r['ccy_code'],'balance':str(currency_cash(r))} for r in rows]}
        elif endpoint=='orders':
            # Fetch the complete native list once. The workflow's adapter page is complete.
            if params.get('page',1)!=1: raise ValueError('Unexpected normalized order page.')
            rows=self._orders(fresh=params.get('status')==1)
            if params.get('status')==1:
                from .api_trading import TERMINAL
                rows=[r for r in rows if r['status'] not in TERMINAL]
            data={'orders':rows,'has_more':False,'count':len(rows)}
        elif endpoint=='order_detail':
            identifier=params.get('order_id_str') or params['order_id']
            current = self._fetch_orders() if params.get('_inside_write') else self._orders()
            rows=[r for r in current if r['id']==identifier]
            if not rows: rows=[r for r in self._orders(history=True,identifier=identifier) if r['id']==identifier]
            if len(rows)!=1: raise ValueError('Exact order is not yet confirmed by the broker.')
            data={'order':rows[0]}
        elif endpoint=='order_info':
            # BSL has no verified per-symbol permission endpoint. Confirm the account's
            # USD ledger, use whole-share US stock tickets, and let the broker enforce
            # instrument permissions at submission. No invented quote or fee-card IDs.
            cash=self.read('cash').payload['data']
            usd_rows=[r for r in cash['cash_balance'] if r['currency']=='USD']
            usd=bool(usd_rows)
            data={'counter_id':params['counter_id'],'buy_lot_size':'1','sell_lot_size':'1',
                  'verified_usd_available':usd_rows[0]['balance'] if len(usd_rows)==1 else None,
                  'channel_infos':{**context,'support_trade':usd,'restricted':False,'settlement_currency':['USD'] if usd else [],
                    'order_type_config':{'MO':{'support_sessions':[1],'support_time_in_forces':[0]},
                                         'LO':{'support_sessions':[1,2],'support_time_in_forces':[0]}}}}
        elif endpoint=='market_status':
            status={'premarket':201,'regular':202,'afterhours':203}.get(market_session(),0)
            data={'market_time':[{'market':'US','timestamp':str(time.time()),'trade_status':status}]}
        else: raise ValueError('Unsupported BSL read operation.')
        return ApiResult(endpoint,200,0,0,'',{'data':data})

    @serialized
    def authenticate_trade(self):
        # The standalone authentication check can start on an expired session.
        # Only recover a failed reconnect here, never retry a refused trade login.
        try:
            self._ensure()
        except AuthenticationRequired:
            self._renew_read_session()
        password=self.settings.get('bosco.tradePassword') or self.state.get('trade_password')
        if not password: raise AuthenticationRequired('Trading password is missing from the private credentials file.')
        response=self.connection.request('login_trade',{'password':password,'terminal_type':'ANDROID'},
            {'device_name':self.state['device_name'],'device_code':self.state['device_code']})
        token=response.findtext('trade_session')
        expiry=response.findtext('trade_expiry_time')
        if not token or not expiry: raise AuthenticationRequired('Trading authentication returned incomplete credentials.')
        self.state.update(trade_session=token,trade_expiry_time=expiry)
        save_session(self.settings.session_path,self.state)
        return {'authenticated':True,'expires_at':expiry}

    def _trade_ready(self):
        self._ensure()
        try: expires=float(broker_time(self.state.get('trade_expiry_time')))
        except ValueError: expires=0
        if not self.state.get('trade_session') or expires-time.time()<60:
            self.authenticate_trade()

    @serialized
    def write(self, operation, body, *, before_send):
        if operation not in ('submit','withdraw'): raise ValueError('Unsupported BSL write operation.')
        try:
            self._trade_ready()
        except AuthenticationRequired:
            self._renew_read_session()
            self._trade_ready()
        extra={'trade_session':self.state['trade_session'],'terminal_type':'ANDROID'}
        if operation=='submit':
            parts=body['counter_id'].split('/')
            if len(parts)!=3 or parts[:2]!=['ST','US']: raise ValueError('Only US stock order submission is supported.')
            fields={'market_code':'USA','stock_code':parts[2],'order_side':body['action'],
                    'trade_type':{'LO':'2','MO':'6'}[body['order_type']],
                    'order_qty':body['quantity'],'ccy_code':'USD'}
            if body['order_type']=='LO': fields['order_price']=body['price']
            # The app leaves order_validity absent for DAY, adding GTD only for expiry orders.
            extra.update(extended_trading='Y' if body['order_type']=='LO' else 'N')
            # A reference value is not presumed to be an idempotency key.
            self._order_batch.invalidate()
            try:
                options = {'msgnum': body['msgnum']} if 'msgnum' in body else {}
                response=self.connection.request('place_order',fields,extra,before_send=before_send,**options)
            finally:
                self._order_batch.invalidate()
            identifier=response.findtext('order_id')
            if not identifier: raise TransportError('Submission reply has no exact order ID.')
            return {'order_id_str':identifier}
        identifier=body['order_id_str']
        # Refresh before cancel so all fields belong to this exact account/order.
        detail=self.read('order_detail',{'order_id_str':identifier,'_inside_write':True}).payload['data']['order']
        if 'retry_identity' in body and not still_working_after_cancel(detail, body['retry_identity']):
            return {'order_id_str':identifier, 'skipped':True}
        return self._withdraw_verified(identifier, detail, before_send=before_send)

    @serialized
    def _withdraw_verified(self, identifier, detail, *, before_send):
        # The IOC workflow has already checked this exact broker row against the
        # account and the original submission. A normal cancel reads it above.
        if str(detail.get('id')) != identifier or any(
                str(detail.get(k, '')) != v for k, v in self.account_context().items()):
            raise ValueError('Cancellation detail does not match the exact account and order.')
        row=detail['native']
        # The read can renew the login and invalidate the earlier trading token.
        # Authenticate again before the cancellation's durable dispatch marker.
        try:
            self._trade_ready()
        except AuthenticationRequired:
            self._renew_read_session()
            self._trade_ready()
        extra={'trade_session':self.state['trade_session'],'terminal_type':'ANDROID'}
        fields={k:row[k] for k in ('market_code','stock_code','order_side','trade_type','order_qty','order_price','order_time','related_order_id') if row.get(k)}
        fields.update(order_id=identifier,terminal_type='ANDROID',ccy_code=row.get('ccy','USD'))
        extra.update({k:row[k] for k in ('extended_trading','order_txn_reference','orderdate','sys_date','consign_id','orderGroupID') if row.get(k)})
        self._order_batch.invalidate()
        try:
            self.connection.request('cancel_order',fields,extra,before_send=before_send)
        finally:
            self._order_batch.invalidate()
        if not self.share_order_reads:
            self.connection.close()
        return {'order_id_str':identifier}

TradingApiClient=ApiClient
