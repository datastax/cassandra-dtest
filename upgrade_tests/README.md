# Running Upgrade Tests

#### Against a local version of Cassandra:
These instructions will get upgrade tests running locally, upgrading to your local source code.
Tests which are not relevant to your local cassandra version (in CASSANDRA_DIR) will be automatically skipped.
This procedure closely mirrors how CI jobs are configured to run upgrade tests.

- export CASSANDRA_DIR=/your/cassandra/location
- export LOCAL_GIT_REPO=/your/cassandra/location/
- run nosetests:
> nosetests -vs upgrade_tests/
- to preview tests names, use:
> nosetests -v --collect-only upgrade_tests/

Note: Only define the LOCAL_GIT_REPO env var if you are testing upgrade to a _single_ local version. For more complicated cases, such as upgrading using multiple local versions, leave this unset and read the section on the upgrade manifest below.

#### Customizing the upgrade path
In most cases the above instructions are what you probably need to do. However, in some instances you may need to further customize the upgrade paths being used, or point to non-local code. This simple [example pr](https://github.com/riptano/cassandra-dtest/pull/1282) demonstrates the basic procedure for building custom upgrade paths; these paths will supercede the normal upgrade tests when run in this fashion.

#### DSE → HCD with a local build
These instructions upgrade a DSE cluster to a locally built HCD. No new options are needed: the
local HCD is the existing `--cassandra-dir`. There is no fallback to a downloaded or released HCD;
if `--cassandra-dir` is not an HCD build, the dedicated test skips with an explicit message.

Requirements:
- Java 11 as the active JDK (`JAVA_HOME` set, `java -version` checked). DSE 6.9 and HCD run on Java 11.
  DSE 6.8 needs Java 8 and `JAVA8_HOME`.
- A locally built HCD, e.g. `/path/to/hcd` (the packaged distribution is found under
  `distribution/hcd/target/hcd`).
- The DSE source version available in the ccm repository (`~/.ccm/repository/<version>`), or downloadable
  with credentials in `~/.ccm/.dse.ini`.
- `cassandra-ccm` with HCD support on `PYTHONPATH`.

`--cassandra-dir` may be an HCD 2.x build (source tree or its packaged distribution) or a packaged HCD 1.x
distribution such as an unpacked `hcd-1.2.7`; the family is detected from the build.

Dedicated tests (DSE → local HCD, with a check that the local jars are the ones running), two of them:
- `test_dse_to_local_hcd_upgrade`: 2 nodes, all stopped, then all started on HCD.
- `test_dse_to_local_hcd_rolling_upgrade`: 3 nodes, one at a time is switched to HCD while the others keep running DSE.
  DSE and HCD nodes are in one cluster in between, so it is expected to fail wherever the two can not talk to each
  other (see the known limits).

> PYTHONPATH=/path/to/cassandra-ccm bin/pytest --execute-upgrade-tests --cassandra-dir=/path/to/hcd upgrade_tests/dse_to_hcd_upgrade_test.py -v -s -p no:flaky

`-p no:flaky` keeps the `flaky` plugin from re-running a failed test, which doubles the run time of a failure (the
rolling test waits up to 400 s for the first HCD node to be noticed by the DSE nodes before it fails).

The DSE source defaults to `current_dse_6_9.version` from the manifest. To use a DSE directory that
is already unpacked, set `DTEST_DSE_SOURCE_DIR`:

> DTEST_DSE_SOURCE_DIR=~/.ccm/repository/6.9.18 PYTHONPATH=/path/to/cassandra-ccm bin/pytest --execute-upgrade-tests --cassandra-dir=/path/to/hcd upgrade_tests/dse_to_hcd_upgrade_test.py -v -s

Matrix test (the generated `TestUpgrade_current_dse_6_9_To_indev_hcd_2_0` class). Select the class
explicitly; a bare `-k test_parallel_upgrade` also selects unrelated classes:

> PYTHONPATH=/path/to/cassandra-ccm bin/pytest --execute-upgrade-tests --cassandra-dir=/path/to/hcd --upgrade-version-selection=releases --upgrade-source-filter=current_dse_6_9 --upgrade-target-filter=indev_hcd_2_0 "upgrade_tests/upgrade_through_versions_test.py::TestUpgrade_current_dse_6_9_To_indev_hcd_2_0::test_parallel_upgrade" -v -s

What the harness does for DSE → HCD, because HCD does not start on DSE data as is:
- Before stopping DSE it drops the `dse_insights_local` and `dse_system_local` keyspaces. They use
  `LocalStrategy`, which HCD rejects at startup (`AssertionError: LocalStrategy should not be used`).
- It starts HCD with `-Dcassandra.ignore_dc=true`, because DSE records datacenter `Cassandra` and
  HCD's snitch reports `datacenter1`.
- After each node starts on HCD it verifies the node runs the local build: install dir, node class,
  `release_version`, the classpath, and the open `hcd-core`/`dse-db` jars all have to come from the
  `--cassandra-dir` build. The test fails if they do not.

How the dedicated test runs ([dse_to_hcd_upgrade_test.py](dse_to_hcd_upgrade_test.py)):
1. start 2 DSE nodes (`DseNode`) and write `ks.data` (100 rows, `CL=ALL`); record the schema;
2. drop the DSE `LocalStrategy` keyspaces, drain and stop the nodes;
3. switch each node to `HcdNode` with `clone:<--cassandra-dir>` and start it on HCD;
4. check that every node runs the local build (see above), that `ks` is still there, run
   `nodetool upgradesstables -a`, and compare schema and rows on every node at `CL=ALL`;
5. write 10 more rows on HCD and read all rows back from every node.

The test is marked `upgrade_test`, so it only runs with `--execute-upgrade-tests`. It skips with an explicit
message when `--cassandra-dir` is not an HCD build, so it is harmless in runs against other products.

`--cassandra-dir` may be the HCD source tree (it is resolved to `distribution/hcd/target/hcd`, which `./mvnw verify`
creates) or the packaged distribution itself. If neither contains a runnable HCD, ccm fails with the build instructions.

What the matrix test needs in addition:
- the manifest DSE version (`current_dse_6_9.version`) in `~/.ccm/repository`, or downloadable (credentials in
  `~/.ccm/.dse.ini` or a `[repositories] dse` entry in `~/.ccm/config`). `DTEST_DSE_SOURCE_DIR` is only read by the
  dedicated test;
- `ccm` as installed from `requirements.txt` (`cassandra-ccm@converged-cassandra`) has to contain the HCD changes of
  the same ticket (HCD-651). When working from a checkout, put it on `PYTHONPATH` as shown above.

Where the DSE → HCD pair comes from: `upgrade_manifest.py` maps `current_dse_6_8` and `current_dse_6_9` to the target
`indev_hcd_2_0`. That target has no version of its own: it only exists when `--cassandra-dir` is an HCD build, and then
its version becomes `clone:<--cassandra-dir>`. With any other `--cassandra-dir` it is skipped (INFO), and with
`RUN_STATIC_UPGRADE_MATRIX` it is skipped with a WARNING, so there is no download or fallback to a released HCD.
The pair is only generated with `--upgrade-version-selection releases` or `all`; the default `indev` does not include it.
`--upgrade-version-selection all --upgrade-target-version-only` (what the dtest-upgrade CI target uses) includes it when
`--cassandra-dir` is HCD.

Known limits (tested 2026-12-09 on macOS arm64, DSE 6.9.18 → HCD 2.0.9-SNAPSHOT and HCD 1.2.7, Java 11):
- Verified: the stop-all dedicated test against HCD 2.0.9-SNAPSHOT and HCD 1.2.7, and `test_parallel_upgrade` of the
  matrix class against HCD 2.0.9-SNAPSHOT.
- The rolling dedicated test (`test_dse_to_local_hcd_rolling_upgrade`) **fails at its first step against both HCD
  2.0.9-SNAPSHOT and HCD 1.2.7**: the first node that is restarted on HCD is never seen as UP by the DSE nodes (400 s
  timeout, `Missing: ['127.0.0.1:7000.* is now UP']`). With HCD 1.2.7 the DSE nodes log
  `Peer /127.0.0.1:7000 has a version (102) that is incompatible with the version this node can handle (1536)` and
  `Error reading SCHEMA.PULL response message ...: Unknown column memtable in table system_schema.tables`; with HCD
  2.0.9-SNAPSHOT the HCD node logs `failed to connect ... ClosedChannelException` towards the DSE nodes (the DSE side was
  not captured). So a cluster with DSE 6.9 and HCD nodes in it does not form, and DSE → HCD has to be done with the whole
  cluster down. The test stays in the suite as the check for a future HCD (or DSE) that can be mixed.
- Not verified: `test_rolling_upgrade` (the continuous writer uses `multiprocessing` with the `spawn` start method and
  `Queue.qsize`, which do not work on macOS, so it never reaches the upgrade), the internode-SSL variants (DSE 6.9
  rejects `server_encryption_options.enabled`; the ccm changes of HCD-267 for SSL are not ported), DSE 6.8 → HCD
  (needs Java 8 for DSE 6.8 and Java 11 for HCD, and `JAVA8_HOME`/`JAVA11_HOME`). Run these on Linux.
- On macOS DSE logs `Collectd is only supported on Linux` at ERROR level. The dedicated test ignores it, the matrix
  class does not, so the matrix test reports a teardown error although its body passed.
- Dropping `dse_insights_local` and `dse_system_local` loses the local DSE Insights data. The other DSE-only keyspaces
  (`dse_system`, `dse_leases`, `solr_admin`, `dse_insights`, `system_backups`, `dse_perf`, `dse_security`) are kept and
  HCD starts with them.
- Only a simple schema (one table, 100 rows) was upgraded. Whether a direct DSE → HCD 2.0 upgrade is supported for
  real data (search, graph, security, DSE-specific table options) is not documented by the HCD project and not covered.

Troubleshooting:
- `AssertionError: LocalStrategy should not be used` when HCD starts: a DSE `LocalStrategy` keyspace was not dropped.
- `Cannot start node if snitch's data center (datacenter1) differs from previous data center (Cassandra)`: the node
  was started without `-Dcassandra.ignore_dc=true`.
- `Found multiple HCD core jar files`: `--cassandra-dir` points to something that holds several `hcd-core` jars; use the
  packaged `distribution/hcd/target/hcd` or run `./mvnw verify` again.
- `AttributeError: 'DseCluster' object has no attribute 'opscenter'`: the cluster class was swapped without resetting
  `dse_username`, `dse_password` and `opscenter` (fixed in `TestUpgrade.reinit_cluster_for_family`).
- `ValueError` about DSE credentials although the version is cached: `DseCluster.load_from_repository` wants
  `~/.ccm/.dse.ini` even for cached versions. Provide the file; the dedicated test with `DTEST_DSE_SOURCE_DIR` does not
  need it.

# How the tests work

### High level

The tests in this submodule are designed to have a single implementation,
which is then automatically run across a variety of upgrade paths. This means
we can implement a single test and get "free" testing of it on all upgrade paths
which should be supported. This gives us testing with a pattern of "write once, run many"
(i.e. write one test and reuse it several times on different configurations).

### The manifest

[upgrade_manifest.py](upgrade_manifest.py) contains metadata and tools concerned with
which upgrade paths to test, and where to find their source. This centralized
location is updated when we need to make changes to which version paths are
upgradeable, and how to find those versions (e.g. via a git tag). This file also
holds useful metadata about particular versions, such as which binary protocol versions
they support, and which java versions they can run on.

There are two important concepts in the manifest. The first is known as a
__variant__. There are two types of variants, 'indev' and 'current'. 'Indev' stands
for 'in development' which just means a version being worked on, such as an actively
developed branch which will eventually become a release. 'Current' stands
for 'current release', which just means the most recently released version. For example,
the manifest might have information about testing an actively developed branch
such as cassandra-3.9. This would have a variant value of 'indev' since it is
referring to a version being actively developed. The most common case is that
testing begins on released versions ('current') and ends on an version being actively
developed ('indev'). This helps ensure that users picking up released versions will
be able to upgrade to the code actively being developed should it become the next
release. If a bug should be discovered then the indev version can be patched since
it is not yet released code.

The second useful concept is that of a __version family__. This simply describes which
'version line' a particular version belongs to. For example, Cassandra 3.0.7 belongs
to the `CASSANDRA_3_0` version family. Organizing specific versions into families allows
us to generalize about support, so we can say, for example that: "2.2.x versions should be
able to upgrade to 3.0.x versions, or 2.2.x versions can skip 3.0.x versions and upgrade
directly to a 3.x version".

### Code generation

As described above, the upgrade testing tools allow a "write once, run many"
pattern, which is to say one test can be written and then reused over a number
of different upgrade paths and configurations. This is made possible through code generation.

For example, a hypothetical test called 'test_authentication_during_upgrade',
would be implemented as a method in an existing class. At runtime we
effectively treat that class as a template, and generate subclasses of it to cover
upgrade paths and configurations of interest. So that singular test once written
can effectively create many tests.

This system greatly reduces the amount of custom code and lowers maintenance debt
significantly as compared to the alternative (the alternative being lots of similar code duplicated many times to test each desired case).

The downside of code generation is that a single Cassandra bug or programming
error can potentially manifest in a noisy fashion with many duplicated error reports.
The good news is, of course, the noise can usually all be fixed with a single
bug fix or test code adjustment.

### Manifest revisited

The manifest and code generation are used together to create the test cases
we are interested in.

First, we query the manifest to determine which upgrade pairs to test. This is done
by calling the __build_upgrade_pairs__ method, which returns a list of upgrade
'pairs'. Each pair represents a starting version (typically a released version, or
in upgrade nomenclature a variant value of 'current'), and a ending version (typically
an unreleased version, or in upgrade nomenclature a variant value of 'indev').

Finally, with each upgrade pair known, we then generate a class to test that upgrade.

### Impact of test runtime environment

Testing practices likely have a separate continuous integration job for
each version of software being tested. So, naturally when we run a test job on 3.0.x,
we should skip any upgrade test cases which aren't relevant to 3.0.x.

To get the correct test cases running, we inspect the test environment to infer
which version family is under test. We then generate _every_ possible upgrade test
case, but skip the non-relevant cases.

When inspecting the test environment to determine which test cases are relevant, the
code also grabs the current git sha, and that particular sha is used as the version
to upgrade to in each relevant case.

(Prior to this system of 'pinning' to the current env's git sha, the tests instead would upgrade to some static code ref like 'cassandra-3.0', which usually differed from the actual
code under test. This old way of testing static versions made interpreting results
confusing.)

# Building a new test

The upgrade testing toolkit makes for relatively painless addition of tests in
existing classes. The basic procedure is to find the correct class, and create a
new method there. For example, to test a specific cql behavior, edit the
[cql_tests.py](cql_tests.py) module and add a new method to the TestCQL class. The
example below assumes the method is being added to a class which extends
[upgrade_base.py](upgrade_base.py):UpgradeTester (this isn't strictly required; one could also choose
to implement their own class and helpers):

    def test_some_new_feature(self):
        cursor = self.prepare()
        # set up some data
        # add some assertions to check state
        # enumerate nodes returning an exclusive connection to each one
        # only the first node is upgraded, the second is left on the beginning version
        for is_upgraded, cursor in self.do_upgrade(cursor):
            # test the system by
            # querying the sessions and make assertions on each one

To preview the test cases, be sure your environment is set up according to the
instructions at the beginning of this document. In your CASSANDRA_DIR check out
the code you are interested in testing. With the env set up and the right
code checked out, you can then preview the created test cases:

    nosetests -v --collect-only upgrade_tests/cql_tests.py

Though that can be very verbose! To reduce the output a bit, you can use something like:

    nosetests -v --collect-only upgrade_tests/cql_tests.py |& grep 'some_test_name'

# Adding a new test module

This procedure is very similar to adding a single test, but requires a little bit more work.
In the above example, the [cql_tests.py](cql_tests.py) module has already been built to do the necessary code generation covering the various upgrade paths, and that module is a good reference for seeing how the code generation works (see the end of the file).

The upgrade tests need to be marked as upgrade tests to be selected for the execution. It happens
implicitly if the test class inherits from `UpgradeTester`. If not, then the base test class,
the test class or the test method needs to be marked with:
```python
@pytest.mark.upgrade_test
```

The basic module creation procedure:

- Add the new module file.
- Add one or many classes to the module file, most typically extending [upgrade_base.py](upgrade_base.py):UpgradeTester
- If you don't extend UpgradeTester, set ```__test__ = False```. This will prevent
nosetests from directly running the base class as a test, since the class is intended
to act as a template and not be directly executed.
- If you don't extend UpgradeTester, mark the base class or each class if no base class with 
`@pytest.mark.upgrade_test`.
- At the end of the module, you'll query the supported upgrade manifest using
[upgrade_manifest.py](upgrade_manifest.py):build_upgrade_pairs. Similar to [cql_tests.py](cql_tests.py) you'll probably want to combine the upgrade paths with other configurations for a more complete test matrix. Don't forget to do the class gen
for each class in your module.
- To accomplish the actual code gen, it's easiest to look at some examples and borrow
logic from another implemented module. The code is a bit difficult to follow, but
it's purpose is pretty straightforward which is just to build a bunch of classes
at runtime that are specialized to each test case.
