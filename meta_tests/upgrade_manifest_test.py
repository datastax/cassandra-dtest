"""
Tests of upgrade_tests/upgrade_manifest.py that don't start any cluster: family detection of local builds (DSE, HCD),
cluster class mapping and the generation of upgrade pairs with and without a local HCD build.

Fake install dirs are created in a temp dir. The real HCD build is used too when it exists (HCD_DIR below, can be
overridden with CCM_TEST_HCD_DIR), the tests that need it are skipped otherwise.
"""
import os
import shutil
import stat
import tempfile
from unittest import TestCase, skipUnless
from unittest.mock import Mock, patch

from ccmlib.cluster import Cluster
from ccmlib.dse.dse_cluster import DseCluster
from ccmlib.hcd.hcd_cluster import HcdCluster

from upgrade_tests import upgrade_manifest as um

# default: the `hcd` checkout next to cassandra-dtest in the workspace
HCD_DIR = os.environ.get('CCM_TEST_HCD_DIR') or os.path.realpath(os.path.join(os.path.dirname(__file__), '..', '..', 'hcd'))
HCD_PACKAGED_DIR = os.path.join(HCD_DIR, 'distribution', 'hcd', 'target', 'hcd')
HAVE_REAL_HCD = os.path.isfile(os.path.join(HCD_PACKAGED_DIR, 'bin', 'hcd')) and os.path.isdir(os.path.join(HCD_PACKAGED_DIR, 'lib'))


def _write(path, content='', executable=False):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, 'w') as f:
        f.write(content)
    if executable:
        os.chmod(path, os.stat(path).st_mode | stat.S_IXUSR)


def make_hcd_dist(root, product_version='2.0.9-SNAPSHOT', cassandra_version='5.0.7.0-abcdef'):
    """ Packaged HCD distribution whose `bin/hcd cassandra -v` prints the given Cassandra version """
    _write(os.path.join(root, 'bin', 'hcd'),
           '#!/bin/sh\nif [ "$1" = "cassandra" ] && [ "$2" = "-v" ]; then echo "%s"; else echo "%s"; fi\n'
           % (cassandra_version, product_version), executable=True)
    _write(os.path.join(root, 'lib', 'hcd-core-%s.jar' % product_version))
    _write(os.path.join(root, 'resources', 'hcd', 'conf', 'hcd.yaml'))
    _write(os.path.join(root, 'resources', 'cassandra', 'conf', 'cassandra.yaml'))
    return root


def make_hcd_source_tree(root, **kwargs):
    """ Root of a built HCD source repository: its own (not runnable) bin/hcd plus the packaged build output """
    _write(os.path.join(root, 'bin', 'hcd'), '#!/bin/sh\necho "not runnable"; exit 1\n', executable=True)
    _write(os.path.join(root, 'build', 'hcd-core-1.2.4-SNAPSHOT.jar'))
    _write(os.path.join(root, 'build', 'hcd-core-2.0.9-SNAPSHOT.jar'))
    make_hcd_dist(os.path.join(root, 'distribution', 'hcd', 'target', 'hcd'), **kwargs)
    return root


def make_dse_dist(root, dse_version='6.9.18', cassandra_version='4.0.0.6918'):
    _write(os.path.join(root, 'bin', 'dse'),
           '#!/bin/sh\nif [ "$1" = "cassandra" ] && [ "$2" = "-v" ]; then echo "%s"; fi\n' % cassandra_version, executable=True)
    _write(os.path.join(root, 'lib', 'dse-core-%s.jar' % dse_version))
    return root


def make_config(cassandra_dir=None, cassandra_version=None, selection='indev', source_filter='', target_filter='', target_only=False):
    options = {
        '--cassandra-dir': cassandra_dir,
        '--cassandra-version': cassandra_version,
        '--upgrade-version-selection': selection,
        '--upgrade-source-filter': source_filter,
        '--upgrade-target-filter': target_filter,
        '--upgrade-target-version-only': target_only,
    }
    config = Mock()
    config.getoption.side_effect = lambda name: options[name]
    config.getini.side_effect = lambda name: None
    return config


class ManifestTestCase(TestCase):
    """ Restores the module level state of the manifest that these tests change """

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix='upgrade-manifest-test-')
        for name in ('CONFIG', 'VERSION_FAMILY', 'RUN_STATIC_UPGRADE_MATRIX', 'CURRENT_JAVA_VERSION'):
            patcher = patch.object(um, name, getattr(um, name))
            patcher.start()
            self.addCleanup(patcher.stop)
        # the JDK handling must not depend on the environment the tests run in
        env = patch.dict(os.environ)
        env.start()
        self.addCleanup(env.stop)
        for var in [v for v in os.environ if v.startswith('JAVA') and v.endswith('_HOME') and v != 'JAVA_HOME']:
            del os.environ[var]
        um.CURRENT_JAVA_VERSION = 11
        um.RUN_STATIC_UPGRADE_MATRIX = False

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def family_of(self, install_dir):
        um.set_config(make_config(cassandra_dir=install_dir))
        return um.VERSION_FAMILY

    def pairs(self, install_dir, **kwargs):
        um.set_config(make_config(cassandra_dir=install_dir, **kwargs))
        return {p.name: p for p in um.build_upgrade_pairs()}


class ClusterClassTest(TestCase):

    def test_get_cluster_class_for_all_families(self):
        for family in (um.DSE_5_1, um.DSE_6_8, um.DSE_6_9):
            self.assertIs(um.get_cluster_class(family), DseCluster, family)
        for family in (um.HCD_1, um.HCD_2):
            self.assertIs(um.get_cluster_class(family), HcdCluster, family)
        for family in (um.CC4, um.CC5, um.CASSANDRA_3_0, um.CASSANDRA_4_0, um.CASSANDRA_5_0, um.TRUNK):
            self.assertIs(um.get_cluster_class(family), Cluster, family)

    def test_dse_6_9_metas_are_in_the_dse_6_9_family(self):
        self.assertEqual(um.current_dse_6_9.family, um.DSE_6_9)
        self.assertEqual(um.indev_dse_6_9.family, um.DSE_6_9)
        self.assertEqual(um.current_dse_6_8.family, um.DSE_6_8)

    def test_hcd_target_meta(self):
        meta = um.indev_hcd_2_0
        self.assertEqual((meta.name, meta.family, meta.variant), ('indev_hcd_2_0', um.HCD_2, 'indev'))
        self.assertEqual((meta.min_proto_v, meta.max_proto_v, meta.java_versions), (4, 5, (11, 17)))
        # a placeholder that can't be resolved by ccm (no downloadable HCD), it is never replaced silently
        self.assertFalse(meta.version.startswith(('clone:', 'github:', 'alias:')))
        self.assertIn(meta, um.LOCAL_BUILD_ONLY_METAS)

    def test_manifest_has_hcd_2_target_only_for_dse_6(self):
        sources_with_hcd = {src.name for src, dsts in um.MANIFEST.items() if um.indev_hcd_2_0 in dsts}
        self.assertEqual(sources_with_hcd, {'current_dse_6_8', 'current_dse_6_9'})
        self.assertNotIn(um.indev_hcd_2_0, um.MANIFEST[um.current_dse_5_1])


class DetectHcdFamilyTest(TestCase):

    def test_cassandra_versions(self):
        self.assertEqual(um.detect_hcd_family('d', '5.0.7.0'), um.HCD_2)
        self.assertEqual(um.detect_hcd_family('d', '5.0.7.0-5dfbe181402c'.split('-')[0]), um.HCD_2)
        self.assertEqual(um.detect_hcd_family('d', '4.0.11.0'), um.HCD_1)

    def test_unsupported_cassandra_version_is_an_explicit_error(self):
        for version in ('5.1.0.0', '3.11.4.0', '11', '4.0.0'):
            with self.assertRaisesRegex(RuntimeError, "HCD install dir.*'%s'" % version):
                um.detect_hcd_family('some-dir', version)


class SetVersionFamilyTest(ManifestTestCase):

    def test_fake_packaged_hcd_2(self):
        self.assertEqual(self.family_of(make_hcd_dist(os.path.join(self.tmp, 'hcd'))), um.HCD_2)

    def test_fake_hcd_source_tree_2(self):
        self.assertEqual(self.family_of(make_hcd_source_tree(os.path.join(self.tmp, 'hcd-repo'))), um.HCD_2)

    def test_fake_hcd_1(self):
        root = make_hcd_dist(os.path.join(self.tmp, 'hcd1'), product_version='1.2.3', cassandra_version='4.0.11.0-abc')
        self.assertEqual(self.family_of(root), um.HCD_1)

    def test_hcd_is_not_misclassified_as_cassandra_2_0(self):
        # the product version of HCD 2.0.9 starts with '2.0', before HCD detection this was CASSANDRA_2_0
        self.assertNotEqual(self.family_of(make_hcd_dist(os.path.join(self.tmp, 'hcd'))), um.CASSANDRA_2_0)

    def test_unsupported_hcd_engine_version_fails(self):
        root = make_hcd_dist(os.path.join(self.tmp, 'hcd'), cassandra_version='5.1.0.0-abc')
        with self.assertRaisesRegex(RuntimeError, 'neither HCD 1.x'):
            self.family_of(root)

    def test_hcd_dir_that_is_not_built_is_an_explicit_error(self):
        # looks like HCD (has bin/hcd) but there is neither a distribution nor lib/hcd-core
        root = os.path.join(self.tmp, 'unbuilt')
        _write(os.path.join(root, 'bin', 'hcd'), '#!/bin/sh\n', executable=True)
        with self.assertRaisesRegex(Exception, 'not an HCD distribution nor a built HCD source tree'):
            self.family_of(root)

    def test_fake_dse_families(self):
        self.assertEqual(self.family_of(make_dse_dist(os.path.join(self.tmp, 'dse69'))), um.DSE_6_9)
        self.assertEqual(self.family_of(make_dse_dist(os.path.join(self.tmp, 'dse68'), '6.8.62', '4.0.0.6862')), um.DSE_6_8)
        self.assertEqual(self.family_of(make_dse_dist(os.path.join(self.tmp, 'dse51'), '5.1.51', '3.11.3.5151')), um.DSE_5_1)

    def test_plain_cassandra_with_version_file(self):
        root = os.path.join(self.tmp, 'cass')
        _write(os.path.join(root, '0.version.txt'), '4.0-beta')
        self.assertEqual(self.family_of(root), um.CASSANDRA_4_0)

    @skipUnless(HAVE_REAL_HCD, 'no local HCD build in %s' % HCD_DIR)
    def test_real_hcd_both_layouts(self):
        self.assertEqual(self.family_of(HCD_DIR), um.HCD_2)
        self.assertEqual(self.family_of(HCD_PACKAGED_DIR), um.HCD_2)

    @skipUnless(os.path.isfile(os.path.expanduser('~/.ccm/repository/6.9.18/bin/dse')), 'DSE 6.9.18 is not cached')
    def test_real_cached_dse(self):
        self.assertEqual(self.family_of(os.path.expanduser('~/.ccm/repository/6.9.18')), um.DSE_6_9)


class BuildUpgradePairsTest(ManifestTestCase):

    HCD_PAIR = 'Upgrade_current_dse_6_9_To_indev_hcd_2_0'

    def hcd_pairs(self, pairs):
        return {name for name in pairs if name.endswith('indev_hcd_2_0')}

    def test_local_hcd_dir_adds_dse_to_hcd_pairs(self):
        root = make_hcd_source_tree(os.path.join(self.tmp, 'hcd-repo'))
        pairs = self.pairs(root, selection='releases')
        self.assertEqual(self.hcd_pairs(pairs), {self.HCD_PAIR})  # DSE 6.8 needs JDK 8, not available here
        pair = pairs[self.HCD_PAIR]
        self.assertEqual(pair.starting_version, '6.9.24')
        # the target is the local build, as supplied
        self.assertEqual(pair.upgrade_version, 'clone:' + root)
        self.assertEqual(pair.upgrade_meta.family, um.HCD_2)
        self.assertEqual(pair.upgrade_meta.name, 'indev_hcd_2_0')

    def test_packaged_dir_is_used_as_supplied(self):
        root = make_hcd_dist(os.path.join(self.tmp, 'hcd'))
        pairs = self.pairs(root, selection='releases')
        self.assertEqual(pairs[self.HCD_PAIR].upgrade_version, 'clone:' + root)

    def test_dse_6_8_to_hcd_when_java_8_is_available(self):
        os.environ['JAVA8_HOME'] = '/some/jdk8'
        pairs = self.pairs(make_hcd_dist(os.path.join(self.tmp, 'hcd')), selection='releases')
        self.assertEqual(self.hcd_pairs(pairs), {'Upgrade_current_dse_6_8_To_indev_hcd_2_0', self.HCD_PAIR})

    def test_dse_5_1_has_no_hcd_2_pair(self):
        os.environ['JAVA8_HOME'] = '/some/jdk8'
        pairs = self.pairs(make_hcd_dist(os.path.join(self.tmp, 'hcd')), selection='all')
        self.assertNotIn('Upgrade_current_dse_5_1_To_indev_hcd_2_0', pairs)

    def test_target_filter_selects_only_the_hcd_pair(self):
        pairs = self.pairs(make_hcd_dist(os.path.join(self.tmp, 'hcd')), selection='releases',
                           source_filter='current_dse_6_9', target_filter='indev_hcd_2_0')
        self.assertEqual(set(pairs), {self.HCD_PAIR})

    def test_default_indev_selection_drops_current_to_indev_cross_family_pairs(self):
        pairs = self.pairs(make_hcd_dist(os.path.join(self.tmp, 'hcd')), selection='indev',
                           source_filter='current_dse_6_9', target_filter='indev_hcd_2_0')
        self.assertEqual(pairs, {})

    def test_jdk_17_only_environment_keeps_hcd_but_drops_dse_6_9(self):
        # DSE 6.9 needs JDK 11 and JAVA11_HOME is not defined: the pair can't run, it is dropped (not failed)
        um.CURRENT_JAVA_VERSION = 17
        pairs = self.pairs(make_hcd_dist(os.path.join(self.tmp, 'hcd')), selection='releases',
                           source_filter='current_dse_6_9', target_filter='indev_hcd_2_0')
        self.assertEqual(pairs, {})
        os.environ['JAVA11_HOME'] = '/some/jdk11'
        pairs = self.pairs(make_hcd_dist(os.path.join(self.tmp, 'hcd')), selection='releases',
                           source_filter='current_dse_6_9', target_filter='indev_hcd_2_0')
        self.assertEqual(set(pairs), {self.HCD_PAIR})

    def test_dse_dir_has_no_hcd_pair_and_no_fallback(self):
        pairs = self.pairs(make_dse_dist(os.path.join(self.tmp, 'dse69')), selection='all')
        self.assertEqual(self.hcd_pairs(pairs), set())
        self.assertIn('Upgrade_current_dse_6_9_To_indev_cc5', pairs)
        # nothing was resolved to a download
        self.assertFalse([p for p in pairs.values() if 'hcd' in str(p.upgrade_version).lower() and not p.upgrade_version.startswith('github:')])

    def test_cassandra_dir_of_another_family_has_no_hcd_pair(self):
        root = os.path.join(self.tmp, 'cass')
        _write(os.path.join(root, '0.version.txt'), '4.0-beta')
        pairs = self.pairs(root, selection='all')
        self.assertEqual(self.hcd_pairs(pairs), set())

    def test_static_matrix_skips_the_hcd_target(self):
        um.RUN_STATIC_UPGRADE_MATRIX = True
        pairs = self.pairs(make_hcd_dist(os.path.join(self.tmp, 'hcd')), selection='all')
        self.assertEqual(self.hcd_pairs(pairs), set())
        self.assertIn('Upgrade_current_dse_6_9_To_indev_cc5', pairs)  # the rest of the static matrix is untouched

    def test_dse_to_cc_pairs_are_the_same_with_and_without_hcd_target_in_the_manifest(self):
        dse_dir = make_dse_dist(os.path.join(self.tmp, 'dse69'))
        with_hcd = self.pairs(dse_dir, selection='all')
        manifest_without_hcd = {src: [d for d in dsts if d is not um.indev_hcd_2_0] for src, dsts in um.MANIFEST.items()}
        with patch.object(um, 'MANIFEST', manifest_without_hcd):
            without_hcd = self.pairs(dse_dir, selection='all')
        self.assertEqual(with_hcd, without_hcd)
        self.assertEqual(sorted(n for n in with_hcd if n.startswith('Upgrade_current_dse_6_9')),
                         ['Upgrade_current_dse_6_9_To_indev_cc4', 'Upgrade_current_dse_6_9_To_indev_cc5'])
        # the local env is DSE, so the CC targets stay on their manifest versions
        self.assertEqual(with_hcd['Upgrade_current_dse_6_9_To_indev_cc5'].upgrade_version, um.indev_cc5.version)

    @skipUnless(HAVE_REAL_HCD, 'no local HCD build in %s' % HCD_DIR)
    def test_real_hcd_build(self):
        for directory in (HCD_DIR, HCD_PACKAGED_DIR):
            pairs = self.pairs(directory, selection='releases', source_filter='current_dse_6_9', target_filter='indev_hcd_2_0')
            self.assertEqual(set(pairs), {self.HCD_PAIR}, directory)
            self.assertEqual(pairs[self.HCD_PAIR].upgrade_version, 'clone:' + directory)
