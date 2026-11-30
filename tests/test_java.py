import pytest

from lightsout.spark import check_java, java_major


@pytest.mark.parametrize("out, major", [
    ('openjdk version "17.0.21" 2026-10-20', 17),
    ('openjdk version "21.0.5" 2024-10-15 LTS', 21),
    ('java version "1.8.0_392"', 8),
    ('openjdk version "11" 2018-09-25', 11),
])
def test_java_major(out, major):
    assert java_major(out) == major


def _fake_jdk(tmp_path, version):
    java = tmp_path / "bin" / "java"
    java.parent.mkdir()
    java.write_text(f"#!/bin/sh\necho 'openjdk version \"{version}\" 2024-10-15' >&2\n")
    java.chmod(0o755)
    return tmp_path


def test_check_java_rejects_21(tmp_path, monkeypatch):
    monkeypatch.setenv("JAVA_HOME", str(_fake_jdk(tmp_path, "21.0.5")))
    with pytest.raises(RuntimeError, match="Java 21.*JAVA_HOME"):
        check_java()


def test_check_java_accepts_17(tmp_path, monkeypatch):
    monkeypatch.setenv("JAVA_HOME", str(_fake_jdk(tmp_path, "17.0.21")))
    check_java()
