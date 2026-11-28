"""Exercise qualification entry points with real generated files, without mocking the gates."""
from copy import deepcopy
import importlib.util
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest


def load(name):
    spec = importlib.util.spec_from_file_location("contract_paths_" + name, Path(__file__).with_name(name + ".py"))
    value = importlib.util.module_from_spec(spec); spec.loader.exec_module(value); return value


freeze_fixture = load("test_checkpoint_storage_calibration_run")
framework_fixture = load("test_checkpoint_storage_framework")
native_fixture = load("test_checkpoint_storage_calibration_check")
build_fixture = load("test_state_recovery_build_contract")
launch_fixture = load("test_checkpoint_storage_check_launch")
check = native_fixture.check
HELPER_CONTAINERS = ("checkpoint-fuse-build-" + "1" * 16, "checkpoint-fuse-smoke-" + "2" * 16)


def put(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    data = value if isinstance(value, bytes) else (json.dumps(value, sort_keys=True) + "\n").encode()
    path.write_bytes(data)
    return check.digest(data)


class CompleteFrozenMatrix:
    def __init__(self, root, framework, *, image_index=None):
        fixture = freeze_fixture.FrozenFixture(root)
        for name in fixture.recipe.iterdir():
            name.write_bytes((freeze_fixture.RECIPE / name.name).read_bytes())
        (root / "calibration/state-recovery/check.py").write_bytes(check.STATE_SOURCE.read_bytes())
        arms = build_fixture.PackagedArmByteIdentityTest().pair(root)
        for mode, path in zip(("correct", "mutant"), arms):
            receipt = fixture.manifest["artifacts"][mode]
            receipt["sha256"] = put(fixture.parent / receipt["path"], path.read_bytes())
        build_path = fixture.parent / fixture.manifest["workloadBuild"]["path"]
        build = json.loads(build_path.read_bytes())
        build.update(version=1, mutation=check.state.MUTATION, releaseBytecodeTarget=11,
                     changedEntries=sorted(["META-INF/MANIFEST.MF", build_fixture.BUILD.IDENTITY]),
                     artifacts=fixture.manifest["artifacts"])
        fixture.manifest["workloadBuild"]["sha256"] = put(build_path, build)
        for number, (name, mode, execution) in enumerate(check.CELLS, 1):
            result = native_fixture.base.fixture(mode, "uninterrupted" if execution == "healthy" else "restart", f"{number:08x}")[0]
            result["identity"] = check.state.runtime_identity(result)
            result["evidence"]["stateRecovery"]["workloadSha256"] = fixture.manifest["artifacts"][mode]["sha256"]
            result["evidence"]["checkpointStorage"] = {"helperManifestSha256": "temporary"}
            result["evidence"]["checkpointStorageFaults"] = [{}] if execution == "eio" else []
            fixture.manifest["runtimeIdentity"] = result["identity"]
            put(fixture.references[name], result)
        helper_path = fixture.parent / "artifacts/helper/build-evidence.json"
        helper = json.loads(helper_path.read_bytes())
        config = fixture.manifest["runtimeIdentity"]["flinkImageId"]
        helper["imageId"] = image_index or config
        digest = "flink@" + (image_index or "sha256:" + "e" * 64)
        # The published PR4 parent has imageInspection but no per-container receipts.
        helper.update(imageDigest=digest, imageInspection={"Id": helper["imageId"], "Os": "linux",
                      "Architecture": "arm64", "RepoDigests": [digest]})
        if image_index:
            helper["containerImageIdentities"] = [{"container": name, "containerImageId": config,
                                                   "inspectedImageId": image_index, "repoDigests": [digest]}
                                                  for name in HELPER_CONTAINERS]
            helper["cleanup"] = [{"container": name, "status": "removed"} for name in reversed(HELPER_CONTAINERS)]
        fixture.manifest["helperBuild"].update(imageId=helper["imageId"], manifestSha256=put(helper_path, helper))
        for path in fixture.references.values():
            result = json.loads(path.read_bytes())
            result["evidence"]["checkpointStorage"]["helperManifestSha256"] = fixture.manifest["helperBuild"]["manifestSha256"]
            put(path, result)
        put(fixture.parent / "manifest.json", fixture.manifest)
        framework.destination = fixture.output / "framework"
        fixture.framework = SimpleNamespace(freeze_framework=lambda destination, **unused: framework.freeze())
        self.manifest = fixture.freeze()
        self.batch = fixture.output


class ContractEntryPointsTest(unittest.TestCase):
    def setUp(self):
        self.framework = framework_fixture.FrameworkFreezeTest()
        self.framework.setUp()
        self.addCleanup(self.framework.tearDown)

    def test_validate_manifest_accepts_complete_real_fixture_and_rejects_tampering(self):
        case = CompleteFrozenMatrix(self.framework.root, self.framework)
        self.assertEqual(case.manifest, check.validate_manifest(case.batch))
        helper = case.batch / "artifacts/helper/bundle/checkpoint-fuse"
        helper.write_bytes(b"changed generated helper")
        with self.assertRaisesRegex(ValueError, "[Hh]ash"):
            check.validate_manifest(case.batch)

    def test_freeze_and_validate_index_pin_distinct_from_observed_image_id(self):
        index = "sha256:" + "9" * 64
        case = CompleteFrozenMatrix(self.framework.root, self.framework, image_index=index)
        self.assertEqual(case.manifest, check.validate_manifest(case.batch))
        self.assertNotEqual(case.manifest["runtimeIdentity"]["flinkImageId"], index)
        for cell in case.manifest["cells"]:
            scenario = (case.batch / cell["catalog"] / (check.SCENARIO + ".yaml")).read_text()
            self.assertEqual(2, scenario.count('image_id: "' + index + '"'))
        helper = json.loads((case.batch / "artifacts/helper/build-evidence.json").read_bytes())
        bindings = helper["containerImageIdentities"]
        for incomplete in (bindings[1:], bindings[:1] * 2, [dict(bindings[0], container="unrelated"), bindings[1]]):
            with self.subTest(incomplete=incomplete), self.assertRaisesRegex(ValueError, "build and smoke"):
                check.audit.verify_helper_build_image(dict(helper, containerImageIdentities=incomplete), index,
                                                      case.manifest["runtimeIdentity"]["flinkImageId"])
        helper["containerImageIdentities"][0]["containerImageId"] = index
        with self.assertRaisesRegex(ValueError, "differs from the frozen runtime"):
            check.audit.verify_helper_build_image(helper, index, case.manifest["runtimeIdentity"]["flinkImageId"])

    def test_legacy_exact_image_inspection_and_modern_per_container_evidence(self):
        pin = "sha256:" + "7" * 64
        build = {"imageId": pin, "imageDigest": "flink@" + pin,
                 "cleanup": [{"container": name, "status": "removed"} for name in HELPER_CONTAINERS]}
        check.audit.verify_helper_build_image(build, pin, pin)
        inspection = {"Id": pin, "Os": "linux", "Architecture": "arm64", "RepoDigests": [build["imageDigest"]]}
        containers = [{"container": name, "containerImageId": pin, "inspectedImageId": pin, "repoDigests": [build["imageDigest"]]}
                      for name in HELPER_CONTAINERS]
        check.audit.verify_helper_build_image(dict(build, imageInspection=inspection), pin, pin)
        with self.assertRaisesRegex(ValueError, "Legacy helper image ID differs"):
            check.audit.verify_helper_build_image(dict(build, imageInspection=inspection), pin, "sha256:" + "1" * 64)
        with self.assertRaisesRegex(ValueError, "differs from build inspection"):
            check.audit.verify_helper_build_image(dict(build, imageInspection=dict(inspection, Architecture="amd64")), pin, pin)
        check.audit.verify_helper_build_image(dict(build, imageInspection=inspection, containerImageIdentities=containers), pin, pin)
        for partial in ({"imageIdentity": {}, "imageInspection": inspection}, {"containerImageIdentities": containers}):
            with self.subTest(field=next(iter(partial))), self.assertRaisesRegex(ValueError, "Incomplete helper image"):
                check.audit.verify_helper_build_image(dict(build, **partial), pin, pin)
        with self.assertRaisesRegex(ValueError, "differs from build inspection"):
            check.audit.verify_helper_build_image(dict(build, imageInspection=dict(inspection, Architecture="amd64"),
                                                containerImageIdentities=containers), pin, pin)

    def execution(self):
        case = CompleteFrozenMatrix(self.framework.root, self.framework)
        cell = case.manifest["cells"][0]
        directory = case.batch / cell["attempts"][0]; directory.mkdir(parents=True)
        settings_sha = put(directory / "settings.xml", launch_fixture.SETTINGS)
        docker_sha = put(directory / "home/.docker/config.json", launch_fixture.DOCKER)
        environment = launch_fixture.environment(directory)
        arguments = ["run", "--catalog-root", str(case.batch / cell["catalog"]), "--scenario", check.SCENARIO,
                     "--artifact-root", str(case.batch), "--offline", "--kafka-log-output", str(directory / "kafka-logs")]
        command = dict(argv=check.framework.command(case.batch / "framework", arguments, "1.44", work_directory=directory),
                       cwd=str(directory), environment=environment, settingsSha256=settings_sha, dockerConfigSha256=docker_sha,
                       frameworkManifestSha256=case.manifest["frameworkFreeze"]["sha256"])
        execution = dict(formatVersion=1, started=True, completed=True, termination="exited", exitCode=0,
                         retentionComplete=True, retentionErrors=[], timeoutSeconds=case.manifest["outerTimeoutSeconds"],
                         frameworkManifestSha256=case.manifest["frameworkFreeze"]["sha256"],
                         commandSha256=put(directory / "command.json", command), elapsedSeconds=1.0,
                         startedAt="2026-01-01T00:00:10+00:00", finishedAt="2026-01-01T00:00:11+00:00")
        put(directory / "execution.json", execution)
        return case, directory, cell, execution

    def test_execution_receipts_use_real_frozen_command_and_empty_configuration(self):
        case, directory, cell, execution = self.execution()
        self.assertEqual(execution, check.execution_receipts(case.batch, directory, cell, case.manifest, 0))
        for field, value in (("retentionComplete", False), ("retentionErrors", ["missing capture"]),
                             ("commandSha256", "0" * 64), ("termination", "timeout"), ("elapsedSeconds", 0)):
            with self.subTest(field=field):
                put(directory / "execution.json", dict(execution, **{field: value}))
                with self.assertRaises(ValueError):
                    check.execution_receipts(case.batch, directory, cell, case.manifest, 0)
        put(directory / "execution.json", execution)
        put(directory / "home/.docker/config.json", b'{"auths":{},"extra":true}\n')
        with self.assertRaises(ValueError):
            check.execution_receipts(case.batch, directory, cell, case.manifest, 0)


if __name__ == "__main__":
    unittest.main()
