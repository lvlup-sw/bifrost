import importlib.util
import unittest
from pathlib import Path
from unittest.mock import Mock

spec = importlib.util.spec_from_file_location('publisher', Path(__file__).resolve().parents[1]/'release/probe-publisher.py')
publisher = importlib.util.module_from_spec(spec)
spec.loader.exec_module(publisher)


def environment(profile):
    workflow = publisher.PROFILES[profile][0]
    return {
        'GITHUB_EVENT_NAME': 'workflow_dispatch', 'GITHUB_REF': 'refs/heads/main',
        'GITHUB_REPOSITORY_ID': '1128754495', 'GITHUB_REPOSITORY': 'lvlup-sw/bifrost',
        'GITHUB_WORKFLOW_REF': f'lvlup-sw/bifrost/.github/workflows/{workflow}@refs/heads/main',
        'ACTIONS_ID_TOKEN_REQUEST_URL': 'https://issuer.actions.githubusercontent.com/token?api-version=2',
        'ACTIONS_ID_TOKEN_REQUEST_TOKEN': 'runner-token',
    }


class PublisherProbeTests(unittest.TestCase):
    def test_wire_probes_exchange_once_for_their_own_package(self):
        for profile in ('strategos-contracts','bifrost-contracts'):
            call = Mock(side_effect=[{'value':'github-token'},{'token':'package-token'}])
            publisher.probe(profile, environment(profile), call)
            self.assertEqual(call.call_count, 2)
            self.assertIn('audience=npm%3Aregistry.npmjs.org', call.call_args_list[0].args[0])
            self.assertEqual(call.call_args.args, (
                'https://registry.npmjs.org/-/npm/v1/oidc/token/exchange/package/@lvlup-sw%2f' + profile,
                'github-token','POST'))

    def test_rejects_untrusted_run_and_token_hosts_before_any_exchange(self):
        for field, value in [('GITHUB_REPOSITORY_ID','1148478806'),('GITHUB_REF','refs/tags/v1'),
                            ('GITHUB_WORKFLOW_REF','other'),('ACTIONS_ID_TOKEN_REQUEST_URL','https://other.invalid')]:
            call = Mock()
            with self.assertRaises(RuntimeError):
                publisher.probe('bifrost-contracts',environment('bifrost-contracts') | {field:value},call)
            call.assert_not_called()

    def test_product_uses_only_preceding_nuget_login(self):
        call = Mock()
        publisher.probe('product',environment('product'),call)
        call.assert_not_called()
