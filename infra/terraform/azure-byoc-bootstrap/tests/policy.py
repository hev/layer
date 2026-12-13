"""Fail-closed source policy for this bounded bootstrap, not a general Azure analyzer."""
import copy
from pathlib import Path
import sys
import unittest

import hcl2

MODULE = Path(__file__).resolve().parents[1]


def load(path):
    resources = {}
    for file in sorted(path.glob('*.tf')):
        with file.open() as stream:
            for block in hcl2.load(stream).get('resource', []):
                for kind, instances in block.items():
                    for name, body in instances.items():
                        resources[kind + '.' + name] = body
    return resources


# Exact actions avoid wildcards, storage keys, IAM escalation, VM run-command,
# and credentials for identities other than the pre-approved cluster identity.
ACTIONS = {
    'Microsoft.Resources/subscriptions/resourceGroups/read',
    'Microsoft.ContainerService/managedClusters/read',
    'Microsoft.ContainerService/managedClusters/write',
    'Microsoft.ContainerService/managedClusters/delete',
    'Microsoft.ContainerService/managedClusters/agentPools/read',
    'Microsoft.ContainerService/managedClusters/agentPools/write',
    'Microsoft.ContainerService/managedClusters/agentPools/delete',
    'Microsoft.ContainerService/managedClusters/listClusterUserCredential/action',
    'Microsoft.Network/virtualNetworks/read',
    'Microsoft.Network/virtualNetworks/subnets/read',
    'Microsoft.Network/virtualNetworks/subnets/join/action',
    'Microsoft.ManagedIdentity/userAssignedIdentities/read',
}


def check(r):
    def require(condition, message):
        if not condition:
            raise ValueError(message)

    expected = {
        'azurerm_resource_group.bootstrap', 'azurerm_virtual_network.ops',
        'azurerm_subnet.ops', 'azurerm_network_security_group.ops',
        'azurerm_subnet_network_security_group_association.ops',
        'azurerm_public_ip.egress', 'azurerm_nat_gateway.ops',
        'azurerm_nat_gateway_public_ip_association.ops',
        'azurerm_subnet_nat_gateway_association.ops',
        'azurerm_storage_account.data', 'azurerm_storage_container.data',
        'azurerm_user_assigned_identity.jump', 'azurerm_role_definition.ops',
        'azurerm_role_assignment.ops', 'azurerm_network_interface.jump',
        'azurerm_linux_virtual_machine.jump',
    }
    require(set(r) == expected, 'Unreviewed resources (including public IPs or RBAC)')
    nsg = r['azurerm_network_security_group.ops']
    rules = nsg['security_rule']
    require(len(rules) == 1, 'No extra ingress rules permitted')
    rule = rules[0]
    for key, value in dict(priority=100, direction='Inbound', access='Deny',
                           protocol='*', source_port_range='*',
                           destination_port_range='*', source_address_prefix='*',
                           destination_address_prefix='*').items():
        require(rule.get(key) == value, 'Must deny all inbound: ' + key)
    require('dynamic' not in nsg, 'Dynamic NSG rules forbidden')
    assoc = r['azurerm_subnet_network_security_group_association.ops']
    require(assoc['subnet_id'] == '${azurerm_subnet.ops.id}' and
            assoc['network_security_group_id'] == '${azurerm_network_security_group.ops.id}',
            'NSG must protect jump subnet')
    require(r['azurerm_nat_gateway_public_ip_association.ops'] == dict(
        nat_gateway_id='${azurerm_nat_gateway.ops.id}',
        public_ip_address_id='${azurerm_public_ip.egress.id}'), 'Public IP must be SNAT only')
    require(r['azurerm_subnet_nat_gateway_association.ops'] == dict(
        subnet_id='${azurerm_subnet.ops.id}',
        nat_gateway_id='${azurerm_nat_gateway.ops.id}'), 'Explicit egress required')
    require(r['azurerm_subnet.ops']['default_outbound_access_enabled'] is False,
            'Implicit outbound access must be disabled')
    nic = r['azurerm_network_interface.jump']
    require('dynamic' not in nic and len(nic['ip_configuration']) == 1, 'Single private NIC config')
    ip = nic['ip_configuration'][0]
    require('public_ip_address_id' not in ip, 'Jump NIC must have no public IP')
    require(ip['subnet_id'] == '${azurerm_subnet.ops.id}', 'Jump subnet required')
    vm = r['azurerm_linux_virtual_machine.jump']
    require(vm['network_interface_ids'] == ['${azurerm_network_interface.jump.id}'], 'Private NIC required')
    require(vm['identity'][0]['identity_ids'] == ['${azurerm_user_assigned_identity.jump.id}'], 'Jump identity required')
    storage = r['azurerm_storage_account.data']
    for key, value in dict(https_traffic_only_enabled=True, min_tls_version='TLS1_2',
                           allow_nested_items_to_be_public=False,
                           shared_access_key_enabled=False).items():
        require(storage.get(key) == value, 'Unsafe storage setting: ' + key)
    require(r['azurerm_storage_container.data']['container_access_type'] == 'private', 'Private container required')
    role = r['azurerm_role_definition.ops']
    require('dynamic' not in role and len(role['permissions']) == 1, 'Static permissions required')
    permissions = role['permissions'][0]
    require(set(permissions['actions']) == ACTIONS, 'Unreviewed ops action; storage and IAM excluded')
    require(permissions.get('data_actions') == [], 'No jump data actions')
    require(permissions.get('not_actions') == ['Microsoft.Storage/storageAccounts/listKeys/action'], 'Explicit key exclusion required')
    rg = '${azurerm_resource_group.bootstrap.id}'
    require(role['scope'] == rg and role['assignable_scopes'] == [rg], 'RG scoped role required')
    assignment = r['azurerm_role_assignment.ops']
    require(assignment == dict(scope=rg,
            role_definition_id='${azurerm_role_definition.ops.role_definition_resource_id}',
            principal_id='${azurerm_user_assigned_identity.jump.principal_id}'), 'Only custom ops assignment permitted')


class PolicyTests(unittest.TestCase):
    def setUp(self):
        self.resources = copy.deepcopy(load(MODULE))

    def test_secure_module(self):
        check(self.resources)

    def test_reject_public_inbound(self):
        self.resources['azurerm_network_security_group.ops']['security_rule'].append(
            dict(direction='Inbound', access='Allow', source_address_prefix='0.0.0.0/0'))
        with self.assertRaises(ValueError):
            check(self.resources)

    def test_reject_public_nic(self):
        self.resources['azurerm_network_interface.jump']['ip_configuration'][0]['public_ip_address_id'] = '${azurerm_public_ip.egress.id}'
        with self.assertRaises(ValueError):
            check(self.resources)

    def test_reject_extra_public_ip(self):
        self.resources['azurerm_public_ip.jump'] = {}
        with self.assertRaises(ValueError):
            check(self.resources)

    def test_reject_blob_reader(self):
        self.resources['azurerm_role_assignment.blob'] = dict(
            principal_id='${azurerm_user_assigned_identity.jump.principal_id}',
            role_definition_name='Storage Blob Data Reader',
            scope='${azurerm_storage_account.data.id}')
        with self.assertRaises(ValueError):
            check(self.resources)

    def test_reject_list_keys(self):
        self.resources['azurerm_role_definition.ops']['permissions'][0]['actions'].append(
            'Microsoft.Storage/storageAccounts/listKeys/action')
        with self.assertRaises(ValueError):
            check(self.resources)

    def test_reject_data_action(self):
        self.resources['azurerm_role_definition.ops']['permissions'][0]['data_actions'] = ['Microsoft.Storage/storageAccounts/blobServices/containers/blobs/read']
        with self.assertRaises(ValueError):
            check(self.resources)

    def test_reject_insecure_storage(self):
        for key, value in dict(https_traffic_only_enabled=False, min_tls_version='TLS1_0',
                               allow_nested_items_to_be_public=True, shared_access_key_enabled=True).items():
            with self.subTest(setting=key):
                mutated = copy.deepcopy(self.resources)
                mutated['azurerm_storage_account.data'][key] = value
                with self.assertRaises(ValueError):
                    check(mutated)


if __name__ == '__main__':
    if len(sys.argv) == 2:
        check(load(Path(sys.argv[1])))
        print('Bootstrap source policy passed')
    else:
        unittest.main(verbosity=2)
