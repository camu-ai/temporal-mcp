"""Tests for the STARTS_WITH guard and the single-pass list_workflows."""

import json
from datetime import datetime, timezone
from unittest.mock import MagicMock

import pytest

from temporal_mcp.handlers import list_guard, workflow_handlers

NOW = datetime(2026, 12, 4, 20, 21, 0, tzinfo=timezone.utc)
TENANT = "x-wf-meta-tenant-id"


@pytest.fixture
def guard_on(monkeypatch):
    monkeypatch.setenv("TEMPORAL_MCP_LIST_PREFIX_GUARD", "true")
    monkeypatch.setenv("TEMPORAL_MCP_LIST_PREFIX_SCOPE_ATTRIBUTES", TENANT)
    monkeypatch.delenv("TEMPORAL_MCP_LIST_PREFIX_MAX_WINDOW_MINUTES", raising=False)


class TestCheckListQuery:
    def test_off_by_default(self, monkeypatch):
        monkeypatch.delenv("TEMPORAL_MCP_LIST_PREFIX_GUARD", raising=False)
        assert list_guard.check_list_query("WorkflowId STARTS_WITH 'email'", NOW) is None

    @pytest.mark.parametrize(
        "query",
        [
            "",
            "WorkflowType = 'newDFeWorkflow'",
            "WorkflowId = 'review_tenant_1_dfe_2'",
            "ExecutionStatus = 'Running'",
        ],
    )
    def test_queries_without_prefix_pass(self, guard_on, query):
        assert list_guard.check_list_query(query, NOW) is None

    @pytest.mark.parametrize(
        "query",
        [
            "WorkflowId STARTS_WITH 'review'",
            "WorkflowType STARTS_WITH 'email' OR WorkflowId STARTS_WITH 'email'",
            "workflowid starts_with 'x'",
            # a 24-hour window is too wide
            "StartTime > '2026-12-03T20:00:00Z' AND WorkflowId STARTS_WITH 'upload'",
            "StartTime BETWEEN '2026-12-03T20:00:00Z' AND '2026-12-04T20:00:00Z' AND WorkflowId STARTS_WITH 'x'",
            # an unparseable time does not count as a window
            "StartTime > 'yesterday' AND WorkflowId STARTS_WITH 'x'",
            # an inequality on the scope attribute does not scope
            f"`{TENANT}` != 'abc' AND WorkflowId STARTS_WITH 'x'",
        ],
    )
    def test_unscoped_prefix_is_refused(self, guard_on, query):
        reason = list_guard.check_list_query(query, NOW)
        assert reason is not None
        assert "WorkflowId = " in reason
        assert TENANT in reason

    @pytest.mark.parametrize(
        "query",
        [
            f"`{TENANT}` = '786960a5' AND WorkflowId STARTS_WITH 'validationWorkflow-'",
            f'{TENANT}="786960a5" AND WorkflowType STARTS_WITH "review"',
            "StartTime > '2026-12-04T19:30:00Z' AND WorkflowId STARTS_WITH 'email'",
            "StartTime >= '2026-12-04 19:21:00' AND WorkflowId STARTS_WITH 'email'",
            "StartTime BETWEEN '2026-11-25T18:34:00Z' AND '2026-11-25T18:36:00Z' AND WorkflowId STARTS_WITH 'automaticValidationWorkflow'",
        ],
    )
    def test_scoped_prefix_passes(self, guard_on, query):
        assert list_guard.check_list_query(query, NOW) is None

    def test_window_is_configurable(self, guard_on, monkeypatch):
        query = "StartTime > '2026-12-04T18:21:00Z' AND WorkflowId STARTS_WITH 'x'"
        assert list_guard.check_list_query(query, NOW) is not None
        monkeypatch.setenv("TEMPORAL_MCP_LIST_PREFIX_MAX_WINDOW_MINUTES", "180")
        assert list_guard.check_list_query(query, NOW) is None

    def test_without_scope_attributes_only_the_window_counts(self, guard_on, monkeypatch):
        monkeypatch.delenv("TEMPORAL_MCP_LIST_PREFIX_SCOPE_ATTRIBUTES")
        reason = list_guard.check_list_query(f"`{TENANT}` = 'a' AND WorkflowId STARTS_WITH 'x'", NOW)
        assert reason is not None
        assert TENANT not in reason


def _workflows(n):
    items = []
    for i in range(n):
        wf = MagicMock()
        wf.id = f"wf-{i}"
        wf.run_id = f"run-{i}"
        wf.workflow_type = "T"
        wf.status = 1
        wf.start_time = datetime(2026, 12, 4, 12, 0, 0)
        items.append(wf)
    return items


def _client(items, calls):
    client = MagicMock()

    async def list_workflows(query):
        calls.append(query)
        for wf in items:
            yield wf

    client.list_workflows = list_workflows
    return client


class TestListWorkflows:
    @pytest.mark.asyncio
    async def test_reads_the_list_once(self):
        calls = []
        result = await workflow_handlers.list_workflows(_client(_workflows(5), calls), {"query": "WorkflowType='T'", "limit": 2})
        response = json.loads(result[0].text)
        assert calls == ["WorkflowType='T'"]
        assert [w["workflow_id"] for w in response["workflows"]] == ["wf-0", "wf-1"]
        assert response["has_more"] is True
        assert response["next_skip"] == 2

    @pytest.mark.asyncio
    async def test_skip_and_last_page(self):
        calls = []
        result = await workflow_handlers.list_workflows(_client(_workflows(5), calls), {"limit": 3, "skip": 2})
        response = json.loads(result[0].text)
        assert [w["workflow_id"] for w in response["workflows"]] == ["wf-2", "wf-3", "wf-4"]
        assert response["has_more"] is False

    @pytest.mark.asyncio
    async def test_exact_fit_has_no_more(self):
        result = await workflow_handlers.list_workflows(_client(_workflows(3), []), {"limit": 3})
        response = json.loads(result[0].text)
        assert response["count"] == 3
        assert response["has_more"] is False

    @pytest.mark.asyncio
    async def test_refused_query_never_reaches_temporal(self, guard_on):
        calls = []
        result = await workflow_handlers.list_workflows(_client(_workflows(3), calls), {"query": "WorkflowId STARTS_WITH 'email'"})
        response = json.loads(result[0].text)
        assert calls == []
        assert "error" in response

    @pytest.mark.asyncio
    async def test_limit_is_capped(self, monkeypatch):
        monkeypatch.setenv("TEMPORAL_MCP_LIST_MAX_LIMIT", "2")
        result = await workflow_handlers.list_workflows(_client(_workflows(5), []), {"limit": 1000})
        response = json.loads(result[0].text)
        assert response["limit"] == 2
        assert response["count"] == 2
        assert response["has_more"] is True
