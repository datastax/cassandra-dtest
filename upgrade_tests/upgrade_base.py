from ccmlib.version import LooseVersion

import logging
import pytest
import os
import psutil
import shutil
import sys
import time

from abc import ABCMeta

from ccmlib.common import get_available_jdk_versions, get_jdk_version_int, get_version_from_build, is_win, update_java_version
from ccmlib.dse.dse_node import DseNode
from ccmlib.hcd.hcd_cluster import resolve_hcd_home
from ccmlib.hcd.hcd_node import HcdNode

from .upgrade_manifest import CASSANDRA_4_0, get_cluster_class

from dtest import Tester, create_ks

logger = logging.getLogger(__name__)

# What differs when the nodes of a cluster are switched from DSE to HCD (see switches_dse_to_hcd()):
#
# - DSE names the datacenter of a SimpleSnitch cluster "Cassandra" (DseSimpleSnitch), HCD calls it "datacenter1".
#   The datacenter that is recorded in the system tables of a DSE node therefore differs from the one of the HCD snitch,
#   and HCD refuses to start unless it is told to ignore it.
DSE_TO_HCD_JVM_ARGS = ['-Dcassandra.ignore_dc=true']
# - DSE creates these keyspaces with LocalStrategy in its distributed schema. HCD (CC5) asserts "LocalStrategy should not
#   be used" while loading such a schema and does not start. They only hold DSE specific data (insights, search resources),
#   so they are dropped from the DSE cluster before it is stopped for the switch.
DSE_LOCAL_STRATEGY_KEYSPACES = ('dse_insights_local', 'dse_system_local')


def switches_dse_to_hcd(node, target_family):
    """ True if `node` (still of the class of the product it currently runs) is about to be switched from DSE to HCD """
    return isinstance(node, DseNode) and get_cluster_class(target_family).getNodeClass() is HcdNode


def prepare_dse_schema_for_hcd(session):
    """ Drops the DSE keyspaces that HCD cannot load, on a running DSE cluster. Needs to be done once per cluster. """
    for keyspace in DSE_LOCAL_STRATEGY_KEYSPACES:
        logger.info("dropping {} (uses LocalStrategy, which HCD does not accept in the schema of the DSE nodes)".format(keyspace))
        session.execute("DROP KEYSPACE IF EXISTS {}".format(keyspace))
    session.cluster.control_connection.wait_for_schema_agreement()


def _jar_dirs_of_classpath(classpath):
    """ The directories that the entries of a java classpath load jars from (resolved): `dir/*` and `dir/x.jar` both give `dir` """
    dirs = set()
    for entry in classpath.split(os.pathsep):
        if entry.endswith('*'):
            entry = entry[:-1]
        elif entry.endswith('.jar'):
            entry = os.path.dirname(entry)
        if entry:
            dirs.add(os.path.realpath(entry))
    return dirs


def _read_process(process, attribute, attempts=10):
    """
    process.cmdline() / process.open_files() of a JVM that has only just been started can fail on macOS with
    AccessDenied (sysctl(KERN_PROCARGS2) -> EIO) while the process is still being set up, so the read is retried.
    A process that stays unreadable still fails the test.
    """
    for attempt in range(attempts):
        try:
            return getattr(process, attribute)()
        except psutil.AccessDenied:
            if attempt == attempts - 1:
                raise
            time.sleep(1)


def assert_node_runs_local_hcd(node, local_build_dir, session, previous_install_dir=None):
    """
    Proves that `node` is running the HCD build in `local_build_dir` (the --cassandra-dir that was supplied: the HCD
    source tree or its packaged distribution) and nothing else, i.e. that no released HCD was downloaded and that the
    node has not been left on DSE:
      1. the node's install dir is the supplied directory and the distribution it runs is the one resolved from it,
      2. the server reports the Cassandra version of that build (`hcd cassandra -v`), not the one of the DSE it came from,
      3. the JVM of the node was started with the jars of that distribution on its classpath and has them open,
         and does not use anything from the previous (DSE) install dir.
    """
    expected_home = os.path.realpath(resolve_hcd_home(local_build_dir))

    assert os.path.realpath(node.get_install_dir()) == os.path.realpath(local_build_dir), \
        "{} runs from {}, not from the supplied HCD build {}".format(node.name, node.get_install_dir(), local_build_dir)
    assert isinstance(node, HcdNode), "{} is a {}, not an HcdNode".format(node.name, type(node).__name__)
    assert os.path.realpath(node.get_hcd_home()) == expected_home

    expected_version = HcdNode.get_version_from_build(local_build_dir, cassandra=True)
    release_version = session.execute("SELECT release_version FROM system.local").one().release_version
    assert release_version.startswith(expected_version.vstring), \
        "{} reports release_version {}, the supplied HCD build is {}".format(node.name, release_version, expected_version.vstring)

    process = psutil.Process(node.pid)
    cmdline = _read_process(process, 'cmdline')
    assert '-Dhcd.server_process' in cmdline, "{} is not an HCD server process: {}".format(node.name, cmdline)
    classpath = cmdline[cmdline.index('-cp') + 1]
    classpath_dirs = _jar_dirs_of_classpath(classpath)
    for jar_dir in ('lib', os.path.join('resources', 'cassandra', 'lib')):
        assert os.path.join(expected_home, jar_dir) in classpath_dirs, \
            "the classpath of {} does not contain {} of {}: {}".format(node.name, jar_dir, expected_home, classpath)
    open_jars = {os.path.realpath(f.path) for f in _read_process(process, 'open_files') if f.path.endswith('.jar')}
    local_jars = {j for j in open_jars if j.startswith(expected_home + os.sep)}
    assert any(os.path.basename(j).startswith('hcd-core-') for j in local_jars), \
        "{} has no hcd-core jar of {} open: {}".format(node.name, expected_home, sorted(open_jars))
    assert any(os.path.basename(j).startswith('dse-db-') for j in local_jars), \
        "{} has no dse-db jar of {} open: {}".format(node.name, expected_home, sorted(open_jars))
    foreign_jars = open_jars - local_jars
    # the engine of any other distribution (e.g. a released HCD)
    unexpected = [j for j in foreign_jars if os.path.basename(j).startswith(('hcd-core-', 'dse-db-'))]
    if previous_install_dir:
        unexpected += [j for j in foreign_jars if j.startswith(os.path.realpath(previous_install_dir) + os.sep)]
    assert not unexpected, "{} has jars open that do not belong to {}: {}".format(node.name, expected_home, unexpected)
    logger.info("{} runs the local HCD build {} (release_version {}, pid {}, {} of its jars open)"
                .format(node.name, expected_home, release_version, node.pid, len(local_jars)))


@pytest.mark.upgrade_test
@pytest.mark.skipif(sys.platform == 'win32', reason='Skip upgrade tests on Windows')
class UpgradeTester(Tester, metaclass=ABCMeta):
    """
    When run in 'normal' upgrade mode without specifying any version to run,
    this will test different upgrade paths depending on what version of C* you
    are testing. When run on 2.1 or 2.2, this will test the upgrade to 3.0.
    When run on 3.0, this will test the upgrade path to trunk. When run on
    versions above 3.0, this will test the upgrade path from 3.0 to HEAD.
    """
    NODES, RF, __test__, CL, UPGRADE_PATH = 2, 1, False, None, None

    @pytest.fixture(autouse=True)
    def fixture_add_additional_log_patterns(self, fixture_dtest_setup):
        # known non-critical bug during teardown:
        # https://issues.apache.org/jira/browse/CASSANDRA-12340
        if fixture_dtest_setup.dtest_config.cassandra_version_from_build < '2.2':
            _known_teardown_race_error = (
                'ScheduledThreadPoolExecutor$ScheduledFutureTask@[0-9a-f]+ '
                'rejected from org.apache.cassandra.concurrent.DebuggableScheduledThreadPoolExecutor'
            )
            fixture_dtest_setup.ignore_log_patterns = fixture_dtest_setup.ignore_log_patterns \
                                                      + [_known_teardown_race_error]

        fixture_dtest_setup.ignore_log_patterns = fixture_dtest_setup.ignore_log_patterns + [
            r'RejectedExecutionException.*ThreadPoolExecutor has shut down',  # see  CASSANDRA-12364
            r'Collectd is only supported on Linux',
        ]

    @pytest.fixture(autouse=True)
    def around_test(self):
        self.validate_class_config()
        logger.info("Upgrade test beginning, setting CASSANDRA_VERSION to {}, and jdk to {}. (Prior values will be restored after test)."
                    .format(self.UPGRADE_PATH.starting_version, self.UPGRADE_PATH.starting_meta.java_version))

        previous_java_home = os.environ['JAVA_HOME']
        previous_cassandra_version = os.environ['CASSANDRA_VERSION'] if 'CASSANDRA_VERSION' in os.environ else None

        os.environ['CASSANDRA_VERSION'] = self.UPGRADE_PATH.starting_version

        yield

        os.environ['JAVA_HOME'] = previous_java_home
        if previous_cassandra_version:
            os.environ['CASSANDRA_VERSION'] = previous_cassandra_version

        # Ignore errors before upgrade on Windows
        # We ignore errors from 2.1, because windows 2.1
        # support is only beta. There are frequent log errors,
        # related to filesystem interactions that are a direct result
        # of the lack of full functionality on 2.1 Windows, and we dont
        # want these to pollute our results.
        if is_win() and self.cluster.version() <= '2.2':
            self.cluster.nodelist()[1].mark_log_for_errors()

    def prepare(self, ordered=False, create_keyspace=True, use_cache=False, use_thrift=False,
                nodes=None, rf=None, protocol_version=None, cl=None, extra_config_options=None, **kwargs):
        nodes = self.NODES if nodes is None else nodes
        rf = self.RF if rf is None else rf

        cl = self.CL if cl is None else cl
        self.CL = cl  # store for later use in do_upgrade

        assert nodes, 2 >= "backwards compatibility tests require at least two nodes"

        self.protocol_version = protocol_version if protocol_version is not None else self.UPGRADE_PATH.starting_meta.max_proto_v

        cluster = self.cluster

        self.reinit_cluster_for_family(self.UPGRADE_PATH.starting_meta)

        # if current jdk is not compatible with starting_version, use the highest available JDK version that is
        if get_jdk_version_int() not in self.UPGRADE_PATH.starting_meta.java_versions:
            available__starting_versions = [v for v in get_available_jdk_versions(os.environ) if v in self.UPGRADE_PATH.starting_meta.java_versions]
            if available__starting_versions:
                update_java_version(jvm_version=available__starting_versions[-1])
            else:
                raise AssertionError("No overlapping versions found between available_versions {} and starting_meta.java_versions {}"
                                 .format(available__starting_versions, self.UPGRADE_PATH.starting_meta.java_versions))

        cluster.set_install_dir(version=self.UPGRADE_PATH.starting_version)

        self.reinit_cluster_for_family(self.UPGRADE_PATH.starting_meta)

        # if current jdk is not compatible with starting_version, use the highest available JDK version that is
        if get_jdk_version_int() not in self.UPGRADE_PATH.starting_meta.java_versions:
            available__starting_versions = [v for v in get_available_jdk_versions(os.environ) if v in self.UPGRADE_PATH.starting_meta.java_versions]
            if available__starting_versions:
                update_java_version(jvm_version=available__starting_versions[-1])
            else:
                raise AssertionError("No overlapping versions found between available_versions {} and starting_meta.java_versions {}"
                                    .format(available__starting_versions, self.UPGRADE_PATH.starting_meta.java_versions))

        self.install_nodetool_legacy_parsing()
        self.fixture_dtest_setup.reinitialize_cluster_for_different_version()

        if ordered:
            cluster.set_partitioner("org.apache.cassandra.dht.ByteOrderedPartitioner")

        if use_cache:
            cluster.set_configuration_options(values={'row_cache_size_in_mb': 100})

        if use_thrift:
            cluster.set_configuration_options(values={'start_rpc': 'true'})

        start_rpc = kwargs.pop('start_rpc', False)
        if start_rpc:
            cluster.set_configuration_options(values={'start_rpc': True})

        cluster.set_configuration_options(values={'internode_compression': 'none', 'endpoint_snitch': 'SimpleSnitch'})

        if extra_config_options:
            cluster.set_configuration_options(values=extra_config_options)

        # XXX - improve when upgrade tests using authenticator|authorizer|role_manager are added and need values preserved/transformed
        default_auth_values = {'authenticator': 'AllowAllAuthenticator', 'authorizer': 'AllowAllAuthorizer', 'role_manager': 'CassandraRoleManager'}
        for option, supported_default_value in default_auth_values.items():
            if option not in cluster._config_options or cluster._config_options[option] != supported_default_value:
                logger.info("Setting {} from {} back to supported default of {}".format(option, cluster._config_options.get(option), supported_default_value))
                cluster.set_configuration_options(values={option: supported_default_value})

        cluster.populate(nodes)
        cluster.start()

        node1 = cluster.nodelist()[0]
        time.sleep(0.2)

        logger.info("nodes started on {}, connecting with protocol_version: {}; cl: ".format(cluster.version(), self.protocol_version, cl))
        if cl:
            session = self.patient_cql_connection(node1, protocol_version=self.protocol_version, consistency_level=cl, **kwargs)
        else:
            session = self.patient_cql_connection(node1, protocol_version=self.protocol_version, **kwargs)
        if create_keyspace:
            create_ks(session, 'ks', rf)

        return session

    def do_upgrade(self, session, use_thrift=False, return_nodes=False, **kwargs):
        """
        Upgrades the first node in the cluster and returns a list of
        (is_upgraded, Session) tuples.  If `is_upgraded` is true, the
        Session is connected to the upgraded node. If `return_nodes`
        is True, a tuple of (is_upgraded, Session, Node) will be
        returned instead.
        """
        node1 = self.cluster.nodelist()[0]
        node2 = self.cluster.nodelist()[1]

        dse_to_hcd = switches_dse_to_hcd(node1, self.UPGRADE_PATH.upgrade_meta.family)
        if dse_to_hcd:
            prepare_dse_schema_for_hcd(session)
        previous_install_dir = node1.get_install_dir()
        session.cluster.shutdown()
        self.install_nodetool_legacy_parsing()

        # stop the nodes, this can fail due to https://issues.apache.org/jira/browse/CASSANDRA-8220 on MacOS
        # for the tests that run against 2.0. You will need to run those in Linux.
        node1.drain()
        node1.stop(gently=True)

        # Ignore errors before upgrade on Windows
        # We ignore errors from 2.1, because windows 2.1
        # support is only beta. There are frequent log errors,
        # related to filesystem interactions that are a direct result
        # of the lack of full functionality on 2.1 Windows, and we dont
        # want these to pollute our results.
        if is_win() and self.cluster.version() <= '2.2':
            node1.mark_log_for_errors()

        logger.debug('upgrading node1 to {}'.format(self.UPGRADE_PATH.upgrade_version))

        if self.reinit_cluster_for_family(self.UPGRADE_PATH.upgrade_meta):
            old_conf = node1.get_conf_dir()
            node1.__class__ = self.cluster.getNodeClass()
            new_conf = node1.get_conf_dir()
            # DSE and HCD nodes keep their configuration in the same directory
            if old_conf != new_conf:
                shutil.copytree(old_conf, new_conf)

        node1.set_install_dir(version=self.UPGRADE_PATH.upgrade_version)
        self.install_legacy_parsing(node1)

        # this is a bandaid; after refactoring, upgrades should account for protocol version
        new_version_from_build = get_version_from_build(node1.get_install_dir())

        # Check if a since annotation with a max_version was set on this test.
        # The since decorator can only check the starting version of the upgrade,
        # so here we check to new version of the upgrade as well.
        if hasattr(self, 'max_version') and self.max_version is not None and new_version_from_build >= self.max_version:
            pytest.skip("Skipping test, new version {} is equal to or higher than "
                        "max version {}".format(new_version_from_build, self.max_version))

        if (new_version_from_build >= '3' and self.protocol_version is not None and self.protocol_version < 3):
            pytest.skip(reason='Protocol version {} incompatible '
                        'with Cassandra version {}'.format(self.protocol_version, new_version_from_build))
        node1.set_log_level(logging.getLevelName(logging.root.level))
        node1.set_configuration_options(values={'internode_compression': 'none'})

        if use_thrift and node1.get_cassandra_version() < '4':
            node1.set_configuration_options(values={'start_rpc': 'true'})

        node1.start(wait_for_binary_proto=True, jvm_args=DSE_TO_HCD_JVM_ARGS if dse_to_hcd else None)

        logger.info("node1 started on {}, connecting with protocol_version: {}; cl: ".format(new_version_from_build, self.protocol_version, self.CL))
        sessions_and_meta = []
        if self.CL:
            session = self.patient_exclusive_cql_connection(node1, protocol_version=self.protocol_version, consistency_level=self.CL, **kwargs)
        else:
            session = self.patient_exclusive_cql_connection(node1, protocol_version=self.protocol_version, **kwargs)
        if dse_to_hcd and self.UPGRADE_PATH.upgrade_version.startswith('clone:'):
            assert_node_runs_local_hcd(node1, self.UPGRADE_PATH.upgrade_version[len('clone:'):], session, previous_install_dir)
        session.set_keyspace('ks')

        if return_nodes:
            sessions_and_meta.append((True, session, node1))
        else:
            sessions_and_meta.append((True, session))

        # open a second session with the node on the old version
        if self.CL:
            session = self.patient_exclusive_cql_connection(node2, protocol_version=self.protocol_version, consistency_level=self.CL, **kwargs)
        else:
            session = self.patient_exclusive_cql_connection(node2, protocol_version=self.protocol_version, **kwargs)
        session.set_keyspace('ks')

        if return_nodes:
            sessions_and_meta.append((False, session, node2))
        else:
            sessions_and_meta.append((False, session))

        # Let the nodes settle briefly before yielding connections in turn (on the upgraded and non-upgraded alike)
        # CASSANDRA-11396 was the impetus for this change, wherein some apparent perf noise was preventing
        # CL.ALL from being reached. The newly upgraded node needs to settle because it has just barely started, and each
        # non-upgraded node needs a chance to settle as well, because the entire cluster (or isolated nodes) may have been doing resource intensive activities
        # immediately before.
        for s in sessions_and_meta:
            time.sleep(5)
            yield s

    def get_version(self):
        node1 = self.cluster.nodelist()[0]
        return node1.get_cassandra_version()

    def get_node_versions(self):
        return [n.get_cassandra_version() for n in self.cluster.nodelist()]

    def node_version_above(self, version):
        return min(self.get_node_versions()) >= version

    def get_node_version(self, is_upgraded):
        """
        Used in places where is_upgraded was used to determine if the node version was >=2.2.
        """
        node_versions = self.get_node_versions()
        assert len({v.vstring for v in node_versions}) <= 2
        return max(node_versions) if is_upgraded else min(node_versions)

    def validate_class_config(self):
        # check that an upgrade path is specified
        subclasses = self.__class__.__subclasses__()
        no_upgrade_path_error = (
            'No upgrade path specified. {klaus} may not be configured to run as a test.'.format(klaus=self.__class__) +
            (' Did you mean to run one of its subclasses, such as {sub}?'.format(sub=subclasses[0])
             if subclasses else
             '')
        )
        assert self.UPGRADE_PATH is not None, no_upgrade_path_error

    def upgrade_version_family(self):
        """
        Returns a hopefully useful version string that can be compared
        to tune test behavior. For trunk this returns trunk, for an earlier
        version like github:apache/cassandra-3.11 it returns a version number
        as a string
        """
        return self.UPGRADE_PATH.upgrade_meta.family

    def upgrade_is_version_4_or_greater(self):
        upgrade_version = LooseVersion(self.upgrade_version_family())
        return upgrade_version >= CASSANDRA_4_0

    def reinit_cluster_for_family(self, meta):
        meta_family_class = get_cluster_class(meta.family)
        if self.cluster.__class__ != meta_family_class:
            logger.info("changing cluster type to {} (from {} bc {})".format(meta_family_class, self.cluster.__class__, meta))
            self.cluster.__class__ = meta_family_class
            # todo – move to `Cluster.reinit()` (so subclasses can reinit their own fields)
            self.cluster._cassandra_version = self.cluster.dse_username = self.cluster.dse_password = self.cluster.opscenter = None
            return True
        return False
