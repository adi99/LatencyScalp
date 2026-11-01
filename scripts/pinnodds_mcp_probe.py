"""Read-only Pinnodds MCP diagnostic; never prints credentials."""
import argparse
import json
import os
from pathlib import Path
import re
import tomllib
import urllib.error
import urllib.request


class PinnoddsMCP:
    def __init__(self):
        config = tomllib.loads((Path.home() / '.codex/config.toml').read_text(encoding='utf-8'))
        settings = config.get('mcp_servers', {}).get('pinnodds', {})
        self.url = settings.get('url', 'https://mcp.pinnodds.com/mcp')
        if self.url != 'https://mcp.pinnodds.com/mcp':
            raise ValueError('Unexpected Pinnodds endpoint')
        name = settings.get('bearer_token_env_var', '')
        self.misconfigured_env_name = bool(name and not os.environ.get(name) and (
            not re.fullmatch(r'[A-Za-z_][A-Za-z_0-9]*', name)
            or (name.startswith('f_') and len(name) > 20)))
        token = os.environ.get(name, '')
        if not token:
            from dotenv import dotenv_values
            token = dotenv_values(Path(__file__).resolve().parents[1] / '.env').get('PINNODDS_API_KEY')
        if not token and self.misconfigured_env_name:
            # A legacy client configuration accidentally stored the token in
            # this field. Use it only at the intended provider, never display it.
            token = name
        if not token:
            raise RuntimeError('No Pinnodds credential is available')
        self._token, self._session, self._id = token, None, 0

    def request(self, method, params=None, *, notification=False):
        self._id += 1
        payload = {'jsonrpc': '2.0', 'method': method}
        if not notification:
            payload['id'] = self._id
        if params is not None:
            payload['params'] = params
        headers = {'Authorization': 'Bearer ' + self._token,
                   'Content-Type': 'application/json', 'Accept': 'application/json, text/event-stream'}
        if self._session:
            headers['Mcp-Session-Id'] = self._session
        request = urllib.request.Request(self.url, data=json.dumps(payload).encode(), headers=headers)
        try:
            with urllib.request.urlopen(request, timeout=20) as response:
                self._session = response.headers.get('Mcp-Session-Id', self._session)
                body = response.read(2_000_000).decode()
        except urllib.error.HTTPError as error:
            raise RuntimeError(f'MCP HTTP {error.code}') from None
        if not body:
            return {}
        if body.lstrip().startswith('{'):
            return json.loads(body)
        messages = [json.loads(line[5:].strip()) for line in body.splitlines() if line.startswith('data:')]
        return next((message for message in reversed(messages) if message.get('id') == self._id), {})

    def initialize(self):
        result = self.request('initialize', {'protocolVersion': '2024-11-05', 'capabilities': {},
            'clientInfo': {'name': 'LatencyScalp-paper-diagnostic', 'version': '1'}})
        if 'error' in result:
            raise RuntimeError('MCP initialization rejected')
        self.request('notifications/initialized', notification=True)

    def call(self, name, arguments):
        result = self.request('tools/call', {'name': name, 'arguments': arguments})
        if 'error' in result:
            raise RuntimeError(f'MCP tool rejected: {name}')
        return result.get('result', {})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--tool', choices=['get_account_usage', 'get_feed_status', 'get_odds_drops', 'get_event_odds'])
    parser.add_argument('--arguments', default='{}')
    args = parser.parse_args()
    client = PinnoddsMCP()
    client.initialize()
    listed = (client.call(args.tool, json.loads(args.arguments)) if args.tool
              else client.request('tools/list').get('result', {}))
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(listed, indent=2), encoding='utf-8')
    print(json.dumps({'connected': True, 'misconfigured_env_name': client.misconfigured_env_name,
                      'tool': args.tool, 'is_error': listed.get('isError', False),
                      'tools': [tool['name'] for tool in listed.get('tools', [])]}))


if __name__ == '__main__':
    main()
