"""Exercise the actual bounded announcement routes; no live credentials or posts."""
import json
import unittest
from unittest.mock import patch

import test_cloud_sign_in_gateway as fixture


class AcceptedLocator(fixture.Echo):
    # Echo the upstream wire, including rejection status. Production Public owns
    # strict locator/canonical/network validation; this fixture spends nothing.
    def do_POST(self):
        value = self.rfile.read(int(self.headers.get('Content-Length', 0)))
        try:
            decoded = json.loads(value)
        except (ValueError, UnicodeError):
            try:
                self.send_error(422)
            except (BrokenPipeError, ConnectionResetError):
                pass
            return
        body = json.dumps({'path': self.path, 'headers': dict(self.headers),
                           'body': decoded}).encode()
        self.send_response(200)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        try:
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass


class SocialActivityGatewayTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.gateways = {}
        try:
            with patch.object(fixture, 'Echo', AcceptedLocator):
                for mode, site in [('prod', 'site.Caddyfile'), ('dev', 'dev-site.Caddyfile')]:
                    cls.gateways[mode] = fixture.Gateway(site)
        except BaseException:
            cls.tearDownClass()
            raise

    @classmethod
    def tearDownClass(cls):
        for gateway in cls.gateways.values():
            gateway.close()

    def request(self, mode, *, method='POST', path=None, headers=None, body=None):
        return self.gateways[mode].request(method,
            path or '/wallet/backend/api/v1/operations/social/notify',
            headers if headers is not None else self.headers(mode),
            body if body is not None else json.dumps({
                'network': 'mainnet' if mode == 'prod' else 'testnet',
                'transaction_id': 'a' * 64,
            }))

    def headers(self, mode):
        return {'Origin': 'https://' + ('dev.' if mode == 'dev' else '') + 'kasanova.app',
                'Sec-Fetch-Site': 'same-origin', 'Content-Type': 'application/json; charset=utf-8',
                **fixture.FORGED}

    def test_only_fixed_announcement_reaches_configured_upstream(self):
        for mode in self.gateways:
            status, _, raw = self.request(mode)
            self.assertEqual(status, 200)
            upstream = json.loads(raw)
            self.assertEqual(upstream['path'], '/api/v1/operations/social/notify')
            self.assertEqual(set(upstream['body']), {'network', 'transaction_id'})
            headers = {k.lower(): v for k, v in upstream['headers'].items()}
            self.assertEqual(headers['x-api-key'], 'fixture-activity-key')
            self.assertEqual(headers['host'], 'fixture-api.invalid')
            self.assertEqual(headers['x-platform'], 'web')
            for denied in ('authorization', 'cookie', 'x-user-id', 'x-qa-explore-nft-mode', 'origin'):
                self.assertNotIn(denied, headers)

    def test_existing_social_compatibility_declaration_survives_configuration_read(self):
        for mode in self.gateways:
            status, _, body = self.gateways[mode].request('GET', '/wallet/backend/api/v1/environment',
                {**fixture.FORGED, 'X-Social-Bridge-Version': '1'})
            self.assertEqual(status, 200)
            headers = {k.lower(): v for k, v in json.loads(body)['headers'].items()}
            self.assertEqual(headers['x-social-bridge-version'], '1')
            self.assertNotIn('x-user-id', headers)
            self.assertNotIn('x-qa-explore-nft-mode', headers)

    def test_missing_unknown_and_forged_compatibility_values_stay_stripped(self):
        for mode in self.gateways:
            for value in (None, '0', '2', 'forged', '1,2'):
                headers = dict(fixture.FORGED)
                if value is not None: headers['X-Social-Bridge-Version'] = value
                status, _, body = self.gateways[mode].request('GET', '/wallet/backend/api/v1/environment', headers)
                self.assertEqual(status, 200)
                self.assertNotIn('x-social-bridge-version', {k.lower(): v for k, v in json.loads(body)['headers'].items()})

    def test_json_media_type_accepts_the_actual_http_utf8_header(self):
        for mode in self.gateways:
            for value in ('application/json', 'application/json; charset=utf-8', 'Application/JSON; charset="UTF-8"'):
                headers = self.headers(mode)
                headers['Content-Type'] = value
                self.assertEqual(self.request(mode, headers=headers)[0], 200)

    def test_missing_foreign_or_same_site_origin_is_denied(self):
        for mode in self.gateways:
            for change in [
                {'Origin': None}, {'Origin': 'https://attacker.invalid'},
                {'Origin': 'https://social.kasanova.app'},
                {'Sec-Fetch-Site': None}, {'Sec-Fetch-Site': 'same-site'},
                {'Sec-Fetch-Site': 'cross-site'}, {'Content-Type': 'text/plain'},
                *({'Content-Type': value} for value in ('application/jsonp', 'application/json+xml', 'application/json; charset=latin-1', 'application/json; profile=forged')),
            ]:
                headers = self.headers(mode)
                for key, value in change.items():
                    if value is None: headers.pop(key)
                    else: headers[key] = value
                with self.subTest(mode=mode, change=change):
                    self.assertEqual(self.request(mode, headers=headers)[0], 404)

    def test_other_routes_queries_methods_and_oversized_body_are_denied(self):
        for mode in self.gateways:
            for method in ('GET', 'PUT', 'PATCH', 'DELETE', 'OPTIONS'):
                self.assertEqual(self.request(mode, method=method)[0], 404)
            for suffix in ('?network=mainnet', '/extra'):
                self.assertEqual(self.request(mode, path='/wallet/backend/api/v1/operations/social/notify'+suffix)[0], 404)
            for path in ('wallets', 'operations/notify', 'operations/kcc20/notify', 'rpc', 'admin'):
                self.assertEqual(self.request(mode, path='/wallet/backend/api/v1/'+path)[0], 404)
            self.assertEqual(self.request(mode, body='x' * 257)[0], 413)


if __name__ == '__main__':
    unittest.main()
