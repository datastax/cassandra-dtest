import logging
import os

import pytest

from cassandra import ConsistencyLevel
from cassandra.query import SimpleStatement

from ccmlib import extension
from ccmlib.common import get_jdk_version_int
from ccmlib.dse.dse_cluster import DseCluster
from ccmlib.hcd.hcd_cluster import HcdCluster
from ccmlib.hcd.hcd_node import HcdNode

from dtest import Tester, create_ks
from .upgrade_base import (DSE_TO_HCD_JVM_ARGS, DSE_LOCAL_STRATEGY_KEYSPACES, assert_node_runs_local_hcd,
                           prepare_dse_schema_for_hcd)
from .upgrade_manifest import current_dse_6_9, indev_hcd_2_0

logger = logging.getLogger(__name__)

# An unpacked DSE distribution to start the cluster with. Without it the version of `current_dse_6_9` in the upgrade manifest
# is used, which ccm takes from its repository cache (~/.ccm/repository) or downloads (needs ~/.ccm/.dse.ini).
DSE_SOURCE_DIR_ENV = 'DTEST_DSE_SOURCE_DIR'

NODES = 2
ROWS = 100


@pytest.mark.upgrade_test
class TestDseToHcdDedicatedUpgrade(Tester):
    """
    Stand-alone end to end upgrade from DSE to the HCD build that is given with --cassandra-dir (the HCD source tree
    that was built with maven, or its packaged distribution), without the upgrade manifest matrix.

    The cluster is started with DSE, data is written, the nodes are drained and stopped, switched to the local HCD build
    and started again. Then the test checks that the nodes really run the jars of that build and that the data and the schema
    are intact.
    """

    @pytest.fixture(autouse=True)
    def fixture_add_additional_log_patterns(self, fixture_dtest_setup):
        fixture_dtest_setup.ignore_log_patterns = (
            r'Collectd is only supported on Linux',  # DSE insights on macOS
            r'RejectedExecutionException.*ThreadPoolExecutor has shut down',
        )

    def _local_hcd_dir(self):
        cassandra_dir = self.fixture_dtest_setup.dtest_config.cassandra_dir
        if cassandra_dir is None or extension.get_cluster_class(cassandra_dir) is not HcdCluster:
            pytest.skip("this test upgrades to a local HCD build: pass it with --cassandra-dir (got {})".format(cassandra_dir))
        return cassandra_dir

    def _use_dse(self):
        """ Turns the cluster that dtest created for the HCD build into a (still empty) DSE cluster """
        cluster = self.cluster
        cluster.__class__ = DseCluster
        # same reset as DseCluster.__init__ does, ccm reads these while it resolves the DSE version
        cluster._cassandra_version = cluster.dse_username = cluster.dse_password = cluster.opscenter = None

        dse_dir = os.environ.get(DSE_SOURCE_DIR_ENV)
        if dse_dir:
            cluster.set_install_dir(install_dir=os.path.expanduser(dse_dir))
        else:
            cluster.set_install_dir(version=current_dse_6_9.version)
        self.fixture_dtest_setup.reinitialize_cluster_for_different_version()
        cluster.set_configuration_options(values={'internode_compression': 'none', 'endpoint_snitch': 'SimpleSnitch'})
        return cluster.get_install_dir()

    def _schema_of(self, session, keyspace):
        columns = session.execute("SELECT table_name, column_name, kind, type FROM system_schema.columns WHERE keyspace_name = %s", [keyspace])
        return sorted((r.table_name, r.column_name, r.kind, r.type) for r in columns)

    def _check_data(self, node, expected_schema, rows):
        session = self.patient_cql_connection(node, keyspace='ks', protocol_version=current_dse_6_9.max_proto_v)
        try:
            assert self._schema_of(session, 'ks') == expected_schema
            result = session.execute(SimpleStatement("SELECT k, c, v FROM data", consistency_level=ConsistencyLevel.ALL))
            assert sorted((r.k, r.c, r.v) for r in result) == sorted(rows)
            for k, c, v in rows:
                row = session.execute(SimpleStatement("SELECT v FROM data WHERE k = %s AND c = %s" % (k, c), consistency_level=ConsistencyLevel.ALL)).one()
                assert row.v == v
        finally:
            session.cluster.shutdown()

    @pytest.mark.timeout(1800)
    def test_dse_to_local_hcd_upgrade(self):
        hcd_dir = self._local_hcd_dir()
        for meta in (current_dse_6_9, indev_hcd_2_0):
            assert get_jdk_version_int() in meta.java_versions, \
                "JAVA_HOME has to be a JDK that both {} and {} run on, {}: the current one is {}".format(
                    current_dse_6_9.name, indev_hcd_2_0.name, set(current_dse_6_9.java_versions) & set(indev_hcd_2_0.java_versions), get_jdk_version_int())

        # 1. DSE cluster with data
        dse_dir = self._use_dse()
        cluster = self.cluster
        cluster.populate(NODES)
        cluster.start(wait_for_binary_proto=True)
        assert [type(n).__name__ for n in cluster.nodelist()] == ['DseNode'] * NODES

        session = self.patient_cql_connection(cluster.nodelist()[0], protocol_version=current_dse_6_9.max_proto_v)
        create_ks(session, 'ks', NODES)
        session.execute("CREATE TABLE ks.data (k int, c int, v text, PRIMARY KEY (k, c))")
        rows = [(i, i % 7, 'value-%d' % i) for i in range(ROWS)]
        insert = session.prepare("INSERT INTO ks.data (k, c, v) VALUES (?, ?, ?)")
        insert.consistency_level = ConsistencyLevel.ALL
        for row in rows:
            session.execute(insert, row)
        session.cluster.control_connection.wait_for_schema_agreement()
        expected_schema = self._schema_of(session, 'ks')
        assert expected_schema, "no schema was read back from DSE"
        dse_keyspaces = {r.keyspace_name for r in session.execute("SELECT keyspace_name FROM system_schema.keyspaces")}
        assert set(DSE_LOCAL_STRATEGY_KEYSPACES) <= dse_keyspaces, \
            "expected DSE to have created {}, found {}".format(DSE_LOCAL_STRATEGY_KEYSPACES, sorted(dse_keyspaces))
        self._check_data(cluster.nodelist()[0], expected_schema, rows)

        # 2. the schema of DSE that HCD can't load is removed while DSE still runs, then DSE is stopped
        prepare_dse_schema_for_hcd(session)
        session.cluster.shutdown()
        for node in cluster.nodelist():
            node.drain()
            node.watch_log_for("DRAINED")
            node.stop(wait_other_notice=False)

        # 3. the nodes are switched to the local HCD build
        local_hcd = 'clone:{}'.format(hcd_dir)
        cluster.__class__ = HcdCluster
        cluster._cassandra_version = None
        for node in cluster.nodelist():
            node.__class__ = HcdNode
            node.set_install_dir(version=local_hcd)
            assert node.get_install_dir() == hcd_dir
            node.set_log_level("INFO")

        for node in cluster.nodelist():
            node.start(wait_other_notice=400, wait_for_binary_proto=True,
                       jvm_args=['-Dcassandra.disable_max_protocol_auto_override=true'] + DSE_TO_HCD_JVM_ARGS)
        cluster.set_install_dir(version=local_hcd)

        # 4. what runs now is the local HCD build, and nothing was lost
        for node in cluster.nodelist():
            session = self.patient_cql_connection(node, protocol_version=indev_hcd_2_0.max_proto_v)
            try:
                assert_node_runs_local_hcd(node, hcd_dir, session, previous_install_dir=dse_dir)
                keyspaces = {r.keyspace_name for r in session.execute("SELECT keyspace_name FROM system_schema.keyspaces")}
                assert 'ks' in keyspaces and not (set(DSE_LOCAL_STRATEGY_KEYSPACES) & keyspaces)
            finally:
                session.cluster.shutdown()
            node.nodetool('upgradesstables -a')
            self._check_data(node, expected_schema, rows)

        # 5. the HCD cluster accepts writes, which are readable from all nodes
        session = self.patient_cql_connection(cluster.nodelist()[0], keyspace='ks', protocol_version=indev_hcd_2_0.max_proto_v)
        try:
            new_rows = [(1000 + i, i, 'hcd-%d' % i) for i in range(10)]
            for row in new_rows:
                session.execute(SimpleStatement("INSERT INTO data (k, c, v) VALUES (%s, %s, '%s')" % row, consistency_level=ConsistencyLevel.ALL))
        finally:
            session.cluster.shutdown()
        for node in cluster.nodelist():
            self._check_data(node, expected_schema, rows + new_rows)
