import logging
import os

import pytest

from cassandra import ConsistencyLevel
from cassandra.query import SimpleStatement

from ccmlib import extension
from ccmlib.common import get_jdk_version_int
from ccmlib.dse.dse_cluster import DseCluster
from ccmlib.dse.dse_node import DseNode
from ccmlib.hcd.hcd_cluster import HcdCluster
from ccmlib.hcd.hcd_node import HcdNode

from dtest import Tester, create_ks
from .upgrade_base import (DSE_TO_HCD_JVM_ARGS, DSE_LOCAL_STRATEGY_KEYSPACES, assert_node_runs_local_hcd,
                           prepare_dse_schema_for_hcd)
from .upgrade_manifest import HCD_2, current_dse_6_9, current_hcd_1, detect_hcd_family, indev_hcd_2_0

logger = logging.getLogger(__name__)

# An unpacked DSE distribution to start the cluster with. Without it the version of `current_dse_6_9` in the upgrade manifest
# is used, which ccm takes from its repository cache (~/.ccm/repository) or downloads (needs ~/.ccm/.dse.ini).
DSE_SOURCE_DIR_ENV = 'DTEST_DSE_SOURCE_DIR'

NODES = 2
ROLLING_NODES = 3
ROWS = 100
# DSE 6.9 speaks protocol v4 at most. HCD 1.x speaks v3 and v4, HCD 2.x v4 and v5, so v4 is used for every connection.
PROTOCOL_VERSION = current_dse_6_9.max_proto_v


@pytest.mark.upgrade_test
class TestDseToHcdDedicatedUpgrade(Tester):
    """
    Stand-alone end to end upgrades from DSE to the HCD build that is given with --cassandra-dir (the HCD source tree
    that was built with maven, or its packaged distribution, HCD 1.x as well as 2.x), without the upgrade manifest matrix.

    Two ways of upgrading are tested, with the same checks:
    - test_dse_to_local_hcd_upgrade: all nodes are stopped, then all are started on HCD (the cluster is down in between).
    - test_dse_to_local_hcd_rolling_upgrade: one node at a time is stopped and restarted on HCD while the others keep
      running DSE, so DSE and HCD nodes are in the same cluster until the last node is switched. Reads and writes at
      CL=ALL go through DSE and HCD coordinators in between. This is expected to fail where DSE and HCD can't be mixed.

    In both the test checks that the nodes really run the jars of that build and that the data and the schema are intact.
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

    def _check_jdk(self, hcd_dir):
        """ The manifest meta of the HCD in `hcd_dir` (HCD 2.x or HCD 1.x), after checking that the JDK suits DSE and that HCD """
        engine_version = HcdNode.get_version_from_build(hcd_dir, cassandra=True).vstring
        hcd_meta = indev_hcd_2_0 if detect_hcd_family(hcd_dir, engine_version) == HCD_2 else current_hcd_1
        usable = set(current_dse_6_9.java_versions) & set(hcd_meta.java_versions)
        assert get_jdk_version_int() in usable, \
            "JAVA_HOME has to be a JDK that both {} and {} run on, {}: the current one is {}".format(
                current_dse_6_9.name, hcd_meta.name, usable, get_jdk_version_int())
        return hcd_meta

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
        session = self.patient_cql_connection(node, keyspace='ks', protocol_version=PROTOCOL_VERSION)
        try:
            assert self._schema_of(session, 'ks') == expected_schema
            result = session.execute(SimpleStatement("SELECT k, c, v FROM data", consistency_level=ConsistencyLevel.ALL))
            assert sorted((r.k, r.c, r.v) for r in result) == sorted(rows)
            for k, c, v in rows:
                row = session.execute(SimpleStatement("SELECT v FROM data WHERE k = %s AND c = %s" % (k, c), consistency_level=ConsistencyLevel.ALL)).one()
                assert row.v == v
        finally:
            session.cluster.shutdown()

    def _create_dse_cluster(self, nodes):
        """
        Starts a DSE cluster of `nodes` nodes with a table of ROWS rows, and prepares its schema for HCD (while it still runs).
        Returns the DSE install dir, the schema of the keyspace and the rows.
        """
        dse_dir = self._use_dse()
        cluster = self.cluster
        cluster.populate(nodes)
        cluster.start(wait_for_binary_proto=True)
        assert [type(n).__name__ for n in cluster.nodelist()] == ['DseNode'] * nodes

        session = self.patient_cql_connection(cluster.nodelist()[0], protocol_version=PROTOCOL_VERSION)
        create_ks(session, 'ks', nodes)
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

        # the schema of DSE that HCD can't load is removed while DSE still runs
        prepare_dse_schema_for_hcd(session)
        session.cluster.shutdown()
        return dse_dir, expected_schema, rows

    def _switch_class_to_hcd(self):
        cluster = self.cluster
        cluster.__class__ = HcdCluster
        cluster._cassandra_version = None

    def _switch_node_to_hcd(self, node, hcd_dir):
        """ Moves a stopped DSE node to the local HCD build and starts it, the data directories stay """
        local_hcd = 'clone:{}'.format(hcd_dir)
        node.__class__ = HcdNode
        node.set_install_dir(version=local_hcd)
        assert node.get_install_dir() == hcd_dir
        node.set_log_level("INFO")
        try:
            node.start(wait_other_notice=400, wait_for_binary_proto=True,
                       jvm_args=['-Dcassandra.disable_max_protocol_auto_override=true'] + DSE_TO_HCD_JVM_ARGS)
        except Exception as e:
            raise AssertionError(
                "{} did not start on HCD and get noticed by the other nodes ({}): {}. When DSE nodes are still running, check the "
                "logs of all nodes for messaging version and schema pull errors: DSE and HCD may not be able to form one cluster."
                .format(node.name, ', '.join('{}: {}'.format(n.name, type(n).__name__) for n in self.cluster.nodelist()), e)) from e

    def _assert_runs_local_hcd(self, node, hcd_dir, dse_dir):
        session = self.patient_cql_connection(node, protocol_version=PROTOCOL_VERSION)
        try:
            assert_node_runs_local_hcd(node, hcd_dir, session, previous_install_dir=dse_dir)
            keyspaces = {r.keyspace_name for r in session.execute("SELECT keyspace_name FROM system_schema.keyspaces")}
            assert 'ks' in keyspaces and not (set(DSE_LOCAL_STRATEGY_KEYSPACES) & keyspaces)
        finally:
            session.cluster.shutdown()

    def _assert_still_runs_dse(self, node, hcd_dir):
        """ A node that was not switched yet is still the DSE it was started with, and not the HCD build """
        assert type(node) is DseNode, "{} is a {}, it should still be DSE".format(node.name, type(node).__name__)
        session = self.patient_cql_connection(node, protocol_version=PROTOCOL_VERSION)
        try:
            release_version = session.execute("SELECT release_version FROM system.local").one().release_version
        finally:
            session.cluster.shutdown()
        hcd_version = HcdNode.get_version_from_build(hcd_dir, cassandra=True).vstring
        assert not release_version.startswith(hcd_version), "{} reports {} which is the HCD build".format(node.name, release_version)

    def _write_rows_at_all(self, node, rows):
        session = self.patient_cql_connection(node, keyspace='ks', protocol_version=PROTOCOL_VERSION)
        try:
            for row in rows:
                session.execute(SimpleStatement("INSERT INTO data (k, c, v) VALUES (%s, %s, '%s')" % row, consistency_level=ConsistencyLevel.ALL))
        finally:
            session.cluster.shutdown()

    @pytest.mark.timeout(1800)
    def test_dse_to_local_hcd_upgrade(self):
        """ All DSE nodes are stopped, then all are started on the local HCD build """
        hcd_dir = self._local_hcd_dir()
        self._check_jdk(hcd_dir)

        # 1. DSE cluster with data, its schema is prepared for HCD
        dse_dir, expected_schema, rows = self._create_dse_cluster(NODES)
        cluster = self.cluster

        # 2. DSE is stopped
        for node in cluster.nodelist():
            node.drain()
            node.watch_log_for("DRAINED")
            node.stop(wait_other_notice=False)

        # 3. the nodes are switched to the local HCD build
        self._switch_class_to_hcd()
        for node in cluster.nodelist():
            node.__class__ = HcdNode
            node.set_install_dir(version='clone:{}'.format(hcd_dir))
            assert node.get_install_dir() == hcd_dir
            node.set_log_level("INFO")
        for node in cluster.nodelist():
            node.start(wait_other_notice=400, wait_for_binary_proto=True,
                       jvm_args=['-Dcassandra.disable_max_protocol_auto_override=true'] + DSE_TO_HCD_JVM_ARGS)
        cluster.set_install_dir(version='clone:{}'.format(hcd_dir))

        # 4. what runs now is the local HCD build, and nothing was lost
        for node in cluster.nodelist():
            self._assert_runs_local_hcd(node, hcd_dir, dse_dir)
            node.nodetool('upgradesstables -a')
            self._check_data(node, expected_schema, rows)

        # 5. the HCD cluster accepts writes, which are readable from all nodes
        new_rows = [(1000 + i, i, 'hcd-%d' % i) for i in range(10)]
        self._write_rows_at_all(cluster.nodelist()[0], new_rows)
        for node in cluster.nodelist():
            self._check_data(node, expected_schema, rows + new_rows)

    @pytest.mark.timeout(3000)
    def test_dse_to_local_hcd_rolling_upgrade(self):
        """
        One DSE node at a time is stopped and restarted on the local HCD build, while the others keep running DSE.
        After each node every node is checked: the switched ones run the local HCD jars, the others are still DSE, and the
        data written so far is readable at CL=ALL from every node, whichever product coordinates. A row is written through
        the node that was just switched, so it is replicated to the DSE and the HCD nodes.
        """
        hcd_dir = self._local_hcd_dir()
        self._check_jdk(hcd_dir)

        dse_dir, expected_schema, rows = self._create_dse_cluster(ROLLING_NODES)
        cluster = self.cluster
        nodes = cluster.nodelist()

        all_rows = list(rows)
        for step, node in enumerate(nodes, 1):
            logger.info("rolling upgrade, step {} of {}: {} goes from DSE to HCD".format(step, len(nodes), node.name))
            node.drain()
            node.watch_log_for("DRAINED")
            node.stop(wait_other_notice=False)
            if step == 1:
                self._switch_class_to_hcd()
            self._switch_node_to_hcd(node, hcd_dir)

            for other in nodes:
                if other in nodes[:step]:
                    self._assert_runs_local_hcd(other, hcd_dir, dse_dir)
                else:
                    self._assert_still_runs_dse(other, hcd_dir)
            node.nodetool('upgradesstables -a')
            for other in nodes:
                self._check_data(other, expected_schema, all_rows)

            new_row = (1000 + step, step, 'hcd-after-step-%d' % step)
            self._write_rows_at_all(node, [new_row])
            all_rows.append(new_row)
            for other in nodes:
                self._check_data(other, expected_schema, all_rows)

        cluster.set_install_dir(version='clone:{}'.format(hcd_dir))
