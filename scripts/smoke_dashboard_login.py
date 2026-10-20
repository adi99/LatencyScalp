"""Container smoke check for the username/password login contract.

Receives disposable test credentials through stdin; never prints them.
Run --initialize only inside the fresh, disposable smoke-test container.
"""
import argparse
from http.cookiejar import CookieJar
import json
import sys
import urllib.error
import urllib.request


def check(credentials, *, initialize=False, base_url='http://127.0.0.1:8080'):
    from src.dashboard.admin import AdminStore, create_account
    store = AdminStore()
    if initialize:
        if store.load() is not None:
            raise RuntimeError('Refusing to replace an existing administrator')
        store.save(create_account(credentials['username'], credentials['password']))

    # A fresh client is required on each run: a container restart ends sessions.
    client = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(CookieJar()))

    def request(path, body=None, method=None, key=None):
        headers = {'Content-Type': 'application/json'}
        if key:
            headers['X-Dashboard-Key'] = key
        req = urllib.request.Request(base_url + path,
                                     data=json.dumps(body).encode() if body is not None else None,
                                     method=method, headers=headers)
        try:
            with client.open(req, timeout=10) as response:
                return response.status, json.load(response)
        except urllib.error.HTTPError as error:
            return error.code, {}

    assert request('/api/snapshot')[0] == 401
    assert request('/api/session', {'token': 'obsolete-login-code'})[0] == 401
    assert request('/api/session', {**credentials, 'password': 'wrong-password'})[0] == 401
    status, session = request('/api/session', credentials)
    assert status == 200 and session['username'] == credentials['username']
    assert request('/api/snapshot')[0] == 401  # Cookie alone is insufficient.
    assert request('/api/snapshot', key=session['key'])[0] == 200
    assert request('/api/session', method='DELETE', key=session['key'])[0] == 200
    assert request('/api/snapshot', key=session['key'])[0] == 401
    print('Username/password login, session key and logout verified.')


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--initialize', action='store_true')
    args = parser.parse_args()
    check(json.load(sys.stdin), initialize=args.initialize)
