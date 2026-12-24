"""Behaviours of this component that no public route exposes. Each is reported 'not certified' with its reason, never passed."""
import pytest

from aiplane.certify import NotCertifiable

pytestmark = pytest.mark.certify("functional")


def test_staging_bytes_are_deleted_after_commit_rejection_and_failure(cfg):
    raise NotCertifiable("staged bytes live in the staging bucket (MinIO or S3), which is not a public API of the component and "
                         "is used only by source sync runs, which need a source the API can register (see the routes checks)")


def test_the_orphan_sweep_removes_stale_items(cfg):
    raise NotCertifiable("no public route triggers SourceService.sweep, and its staleness threshold is 7 days")


def test_a_source_sync_ingests_and_removes_documents(cfg):
    raise NotCertifiable("a sync needs a registered link or connector source with a reachable external system (see the routes checks)")
