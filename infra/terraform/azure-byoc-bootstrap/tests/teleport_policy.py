"""Offline source guardrails for the reviewed enrollment hook."""
from pathlib import Path
import unittest

MODULE = Path(__file__).resolve().parents[1]


def check(text):
    required = ['version=18.11.10', "--proto '=https' --proto-redir '=https'", 'https://cdn.teleport.dev/', 'sha256sum -c -', 'method: azure', 'token_name: "${TELEPORT_TOKEN_NAME}"', 'proxy_server: "${TELEPORT_PROXY}"', 'client_id: "${TELEPORT_AZURE_CLIENT_ID}"', 'listen_addr: 127.0.0.1:3022', 'systemctl enable --now teleport', 'auth_service:\n  enabled: false', 'proxy_service:\n  enabled: false']
    if any(s not in text for s in required) or any(s in text for s in ['auth_token:', 'method: token', 'http://', '0.0.0.0', 'PRIVATE KEY', 'client_secret:']):
        raise ValueError('Unsafe or unreviewed join configuration')


class JoinPolicy(unittest.TestCase):
    def test_hook(self):
        check((MODULE / 'scripts/teleport-azure-join.sh').read_text())

    def test_negative_mutations(self):
        text = (MODULE / 'scripts/teleport-azure-join.sh').read_text()
        for before, after in [('method: azure', 'method: token'), ('https://', 'http://'), ('127.0.0.1:3022', '0.0.0.0:3022'), ('--proto-redir', '--bad'), ('client_id:', 'client_secret:')]:
            with self.subTest(mutation=after), self.assertRaises(ValueError):
                check(text.replace(before, after))

    def test_lean_outputs(self):
        import hcl2
        with (MODULE / 'variables.tf').open() as f:
            variables = {k: v for b in hcl2.load(f)['variable'] for k, v in b.items()}
        self.assertEqual(variables['vm_size']['default'], 'Standard_B2ts_v2')
        with (MODULE / 'outputs.tf').open() as f:
            outputs = {k: v for b in hcl2.load(f)['output'] for k, v in b.items()}
        self.assertEqual(outputs['nat_gateway_id']['value'], '${azurerm_nat_gateway.ops.id}')


if __name__ == '__main__':
    unittest.main(verbosity=2)
