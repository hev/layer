"""Bounded source policy: no plan, state, credentials or cloud calls."""
import copy
import json
from pathlib import Path
import sys
import unittest
import hcl2

MODULE = Path(__file__).resolve().parents[1]


def load(path):
    result = {}
    for file in path.glob('*.tf'):
        with file.open() as stream:
            for kind, blocks in hcl2.load(stream).items():
                if kind in ('resource', 'output', 'variable', 'data'):
                    for block in blocks:
                        for name, body in block.items():
                            if kind in ('resource', 'data'):
                                for label, value in body.items():
                                    result[('data.' if kind == 'data' else '') + name + '.' + label] = value
                            else:
                                result[kind + '.' + name] = body
    return result


def check(r):
    def require(ok, reason):
        if not ok:
            raise ValueError(reason)
    expected_resources = {
        'aws_security_group.teleport', 'aws_s3_bucket.recordings',
        'aws_s3_bucket_public_access_block.recordings', 'aws_s3_bucket_versioning.recordings',
        'aws_s3_bucket_server_side_encryption_configuration.recordings', 'aws_iam_role.teleport',
        'aws_iam_role_policy_attachment.ssm', 'aws_iam_role_policy.recordings',
        'aws_iam_instance_profile.teleport', 'aws_instance.teleport', 'aws_eip.teleport',
        'data.aws_ami.ubuntu',
    }
    require({k for k in r if not k.startswith(('variable.', 'output.'))} == expected_resources,
            'No unreviewed resources or data sources that could put secrets in state')
    require(r['aws_iam_role_policy_attachment.ssm']['policy_arn'] == 'arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore', 'Only SSM managed policy')
    require(set(k for k in r if k.startswith('variable.')) == {
        'variable.' + name for name in ('region', 'name', 'public_hostname', 'acme_email',
        'vpc_id', 'subnet_id', 'instance_type', 'recordings_bucket_name', 'enable_acme_http')},
        'Only reviewed non-secret inputs')
    sg = r['aws_security_group.teleport']
    require(sg['ingress'] == [dict(from_port=443, to_port=443, protocol='tcp', cidr_blocks=['0.0.0.0/0'])], 'Only HTTPS ingress')
    dynamic = sg['dynamic'][0]['ingress']
    require(dynamic['for_each'] == '${var.enable_acme_http ? [80] : []}', 'Only optional HTTP')
    require(dynamic['content'][0] == dict(from_port='${ingress.value}', to_port='${ingress.value}', protocol='tcp', cidr_blocks=['0.0.0.0/0']), 'Only HTTP dynamic rule')
    require(not any(k.startswith(('aws_vpc_security_group_ingress_rule.', 'aws_security_group_rule.')) for k in r), 'No extra ingress resources')
    vm = r['aws_instance.teleport']
    require(vm['metadata_options'][0]['http_tokens'] == 'required', 'IMDSv2 required')
    require(vm['root_block_device'][0]['encrypted'] is True and vm['root_block_device'][0]['volume_type'] == 'gp3', 'Encrypted gp3 required')
    block = r['aws_s3_bucket_public_access_block.recordings']
    require(block == dict(bucket='${aws_s3_bucket.recordings.id}', block_public_acls=True, block_public_policy=True, ignore_public_acls=True, restrict_public_buckets=True), 'Private bucket required')
    require(r['aws_s3_bucket_versioning.recordings']['versioning_configuration'][0]['status'] == 'Enabled', 'Versioning required')
    require(r['aws_s3_bucket_server_side_encryption_configuration.recordings']['rule'][0]['apply_server_side_encryption_by_default'][0]['sse_algorithm'] == 'AES256', 'Encryption required')
    outputs = {k: v for k, v in r.items() if k.startswith('output.')}
    require(set(outputs) == {'output.public_ip', 'output.instance_id', 'output.recordings_bucket_name', 'output.next_step_dns'}, 'No unreviewed outputs')
    require(outputs['output.public_ip']['value'] == '${aws_eip.teleport.public_ip}' and outputs['output.instance_id']['value'] == '${aws_instance.teleport.id}' and outputs['output.recordings_bucket_name']['value'] == '${aws_s3_bucket.recordings.id}', 'Only public identifiers output')
    require(outputs['output.next_step_dns']['value'] == 'Create a Cloudflare DNS-only (grey-cloud) A record ${var.public_hostname} -> ${aws_eip.teleport.public_ip}; proxy OFF for ALPN/mTLS.', 'DNS instruction contains only public metadata')
    text = json.dumps(r).lower()
    require(not any(word in text for word in ('private_key', 'secret_key', 'access_key', 'random_password', 'tls_private_key', 'auth_token')), 'No secret inputs/resources in state')
    policy = r['aws_iam_role_policy.recordings']['policy']
    require('s3:*' not in policy and 'Resource = "*"' not in policy and 'aws_s3_bucket.recordings.arn' in policy, 'Bucket scoped S3 policy')


class PolicyTests(unittest.TestCase):
    def test_secure_module(self):
        check(load(MODULE))

    def test_reject_mutations(self):
        original = load(MODULE)
        mutations = [
            ('aws_security_group.teleport', lambda b: b['ingress'][0].update(from_port=22)),
            ('aws_security_group.teleport', lambda b: b['dynamic'][0]['ingress']['content'][0].update(to_port=22)),
            ('aws_instance.teleport', lambda b: b['metadata_options'][0].update(http_tokens='optional')),
            ('aws_instance.teleport', lambda b: b['root_block_device'][0].update(encrypted=False)),
            ('aws_s3_bucket_public_access_block.recordings', lambda b: b.update(block_public_policy=False)),
            ('aws_s3_bucket_versioning.recordings', lambda b: b['versioning_configuration'][0].update(status='Suspended')),
            ('output.public_ip', lambda b: b.update(value='${var.secret_key}')),
            ('aws_iam_role_policy.recordings', lambda b: b.update(policy='s3:*')),
        ]
        for key, mutate in mutations:
            with self.subTest(resource=key):
                r = copy.deepcopy(original)
                mutate(r[key])
                with self.assertRaises(ValueError):
                    check(r)

    def test_reject_secret_state_resource(self):
        r = load(MODULE)
        r['data.aws_secretsmanager_secret_version.credentials'] = {}
        with self.assertRaises(ValueError):
            check(r)

    def test_reject_secret_output(self):
        r = load(MODULE)
        r['output.credentials'] = {'value': 'example-secret'}
        with self.assertRaises(ValueError):
            check(r)


if __name__ == '__main__':
    if len(sys.argv) == 2:
        check(load(Path(sys.argv[1])))
        print('AWS source policy passed')
    else:
        unittest.main(verbosity=2)
