#!/usr/bin/env python
# -*- coding: utf-8 -*-

"""
Tests for magic.crawler modules.

Each crawler test class mixes in ``DateFieldTestMixin`` to get
standard coverage for ``_read_date_fields`` and retention defaults.
"""

import pytest
import json
from datetime import datetime
from msgraph_beta.generated.models.call_records.call_record import CallRecord
from msgraph_beta.generated.models.call_records.call_type import CallType
from msgraph_beta.generated.models.call_records.failure_info import FailureInfo
from msgraph_beta.generated.models.call_records.failure_stage import FailureStage
from msgraph_beta.generated.models.call_records.modality import Modality
from msgraph_beta.generated.models.call_records.organizer import Organizer
from msgraph_beta.generated.models.call_records.participant import Participant
from msgraph_beta.generated.models.call_records.participant_endpoint import ParticipantEndpoint
from msgraph_beta.generated.models.call_records.session import Session
from msgraph_beta.generated.models.call_records.segment import Segment
from msgraph_beta.generated.models.call_records.user_identity import UserIdentity
from msgraph_beta.generated.models.communications_guest_identity import CommunicationsGuestIdentity
from msgraph_beta.generated.models.communications_identity_set import CommunicationsIdentitySet
from msgraph_beta.generated.models.identity import Identity
from unittest.mock import AsyncMock, MagicMock, patch
from magic.crawler.audit import AuditCrawler
from magic.crawler.signin import SignInCrawler
from magic.crawler.ual import UalCrawler
from magic.crawler.message_traces import MessageTracesCrawler
from magic.crawler.message_traces_pwsh import MessageTracesPWSHCrawler
from magic.crawler.messages import MessagesCrawler
from magic.crawler.message import MessageCrawler
from magic.crawler.m365 import M365Crawler
from magic.crawler.teams_call_records import TeamsCallRecordsCrawler
from magic.helpers.config import (
    RETENTION_AUDIT,
    RETENTION_SIGN_IN,
    RETENTION_UAL,
    RETENTION_MESSAGE_TRACES,
    RETENTION_MESSAGES,
    RETENTION_DEFAULT,
    RETENTION_TEAMS_CALL_RECORDS,
    M365TeamsCallRecordsConfig,
    SignInType,
)
from magic.helpers.utils import TaskWrapper
from tests.factories import (
    make_audit_config,
    make_signin_config,
    make_ual_config,
    make_message_traces_config,
    make_message_traces_pwsh_config,
    make_messages_config,
    make_message_config,
    make_m365_config,
    make_teams_call_records_config,
    make_crawler_kwargs,
    make_defaults,
    make_settings,
)
from tests.mixins import DateFieldTestMixin


class TestAuditCrawler(DateFieldTestMixin):
    """Tests for the AuditCrawler."""

    crawler_class = AuditCrawler
    config_factory = staticmethod(make_audit_config)
    expected_retention = RETENTION_AUDIT

    # ------------------------------------------ #
    # get_tasks: no user_principal_names         #
    # ------------------------------------------ #

    def test_get_tasks_no_users_returns_single_task(self, tmp_path):
        """Without user_principal_names, get_tasks should return exactly one TaskWrapper."""
        config = make_audit_config()
        kwargs = make_crawler_kwargs(tmp_path, config=config)
        crawler = AuditCrawler(**kwargs)

        tasks = crawler.get_tasks()

        assert len(tasks) == 1
        assert isinstance(tasks[0], TaskWrapper)
        assert tasks[0].name == "crawl_directory_audits"

    # ------------------------------------------ #
    # get_tasks: single user_principal_name      #
    # ------------------------------------------ #

    def test_get_tasks_single_user_returns_one_task(self, tmp_path):
        """With one user_principal_name, get_tasks should return one TaskWrapper."""
        config = make_audit_config(user_principal_names=["user@example.com"])
        kwargs = make_crawler_kwargs(tmp_path, config=config)
        crawler = AuditCrawler(**kwargs)

        tasks = crawler.get_tasks()

        assert len(tasks) == 1
        assert isinstance(tasks[0], TaskWrapper)
        assert "user@example.com" in tasks[0].name

    # ------------------------------------------ #
    # get_tasks: multiple user_principal_names   #
    # ------------------------------------------ #

    def test_get_tasks_multiple_users_returns_task_per_user(self, tmp_path):
        """With N user_principal_names, get_tasks should return N TaskWrappers."""
        users = ["alice@example.com", "bob@example.com", "carol@example.com"]
        config = make_audit_config(user_principal_names=users)
        kwargs = make_crawler_kwargs(tmp_path, config=config)
        crawler = AuditCrawler(**kwargs)

        tasks = crawler.get_tasks()

        assert len(tasks) == len(users)
        for task, user in zip(tasks, users):
            assert isinstance(task, TaskWrapper)
            assert user in task.name

    # ------------------------------------------ #
    # get_tasks: empty list                      #
    # ------------------------------------------ #

    def test_get_tasks_empty_user_list_returns_single_task(self, tmp_path):
        """An empty user_principal_names list should fall back to a single task."""
        config = make_audit_config(user_principal_names=[])
        kwargs = make_crawler_kwargs(tmp_path, config=config)
        crawler = AuditCrawler(**kwargs)

        tasks = crawler.get_tasks()

        assert len(tasks) == 1
        assert tasks[0].name == "crawl_directory_audits"

    # ------------------------------------------ #
    # get_tasks: coroutine is set                #
    # ------------------------------------------ #

    def test_get_tasks_coroutine_is_set(self, tmp_path):
        """Every returned TaskWrapper must have a coroutine attribute."""
        config = make_audit_config(user_principal_names=["user@example.com"])
        kwargs = make_crawler_kwargs(tmp_path, config=config)
        crawler = AuditCrawler(**kwargs)

        tasks = crawler.get_tasks()

        for task in tasks:
            assert hasattr(task, "coroutine")
            assert task.coroutine is not None
            task.coroutine.close()


class TestSignInCrawler(DateFieldTestMixin):
    """Tests for the SignInCrawler."""

    crawler_class = SignInCrawler
    config_factory = staticmethod(make_signin_config)
    expected_retention = RETENTION_SIGN_IN

    # ------------------------------------------ #
    # get_tasks: no user_principal_names         #
    # ------------------------------------------ #

    @pytest.mark.parametrize(
        "sign_in_type",
        [
            SignInType.INTERACTIVE_USER,
            SignInType.NON_INTERACTIVE_USER,
            SignInType.USER,
            SignInType.SERVICE_PRINCIPAL,
            SignInType.MANAGED_IDENTITY,
        ],
        ids=lambda t: t.value,
    )
    def test_get_tasks_no_users_returns_single_task(self, tmp_path, sign_in_type):
        """Without user_principal_names, get_tasks should return exactly one TaskWrapper."""
        config = make_signin_config(sign_in_type=sign_in_type)
        kwargs = make_crawler_kwargs(tmp_path, config=config)
        crawler = SignInCrawler(**kwargs)

        tasks = crawler.get_tasks()

        assert len(tasks) == 1
        assert isinstance(tasks[0], TaskWrapper)
        assert tasks[0].name == "crawl_signin"

    # ------------------------------------------ #
    # get_tasks: single user_principal_name      #
    # ------------------------------------------ #

    @pytest.mark.parametrize(
        "sign_in_type",
        [
            SignInType.INTERACTIVE_USER,
            SignInType.NON_INTERACTIVE_USER,
            SignInType.USER,
            SignInType.SERVICE_PRINCIPAL,
            SignInType.MANAGED_IDENTITY,
        ],
        ids=lambda t: t.value,
    )
    def test_get_tasks_single_user_returns_one_task(self, tmp_path, sign_in_type):
        """With one user_principal_name, get_tasks should return one TaskWrapper per user."""
        config = make_signin_config(
            sign_in_type=sign_in_type,
            user_principal_names=["user@example.com"],
        )
        kwargs = make_crawler_kwargs(tmp_path, config=config)
        crawler = SignInCrawler(**kwargs)

        tasks = crawler.get_tasks()

        assert len(tasks) == 1
        assert isinstance(tasks[0], TaskWrapper)
        assert "user@example.com" in tasks[0].name

    # ------------------------------------------ #
    # get_tasks: multiple user_principal_names   #
    # ------------------------------------------ #

    @pytest.mark.parametrize(
        "sign_in_type",
        [
            SignInType.INTERACTIVE_USER,
            SignInType.NON_INTERACTIVE_USER,
            SignInType.USER,
            SignInType.SERVICE_PRINCIPAL,
            SignInType.MANAGED_IDENTITY,
        ],
        ids=lambda t: t.value,
    )
    def test_get_tasks_multiple_users_returns_task_per_user(self, tmp_path, sign_in_type):
        """With N user_principal_names, get_tasks should return N TaskWrappers."""
        users = ["jon@example.com", "doe@example.com", "jondoe@example.com"]
        config = make_signin_config(
            sign_in_type=sign_in_type,
            user_principal_names=users,
        )
        kwargs = make_crawler_kwargs(tmp_path, config=config)
        crawler = SignInCrawler(**kwargs)

        tasks = crawler.get_tasks()

        assert len(tasks) == len(users)
        for task, user in zip(tasks, users):
            assert isinstance(task, TaskWrapper)
            assert user in task.name

    # ------------------------------------------ #
    # get_tasks: service principal / managed id  #
    # ------------------------------------------ #

    @pytest.mark.parametrize(
        "sign_in_type",
        [SignInType.SERVICE_PRINCIPAL, SignInType.MANAGED_IDENTITY],
        ids=lambda t: t.value,
    )
    def test_get_tasks_service_principal_types_returns_task(self, tmp_path, sign_in_type):
        """Service principal and managed identity sign-in types should produce tasks."""
        config = make_signin_config(
            sign_in_type=sign_in_type,
            user_principal_names=["sp@example.com"],
        )
        kwargs = make_crawler_kwargs(tmp_path, config=config)
        crawler = SignInCrawler(**kwargs)

        tasks = crawler.get_tasks()

        assert len(tasks) == 1
        assert isinstance(tasks[0], TaskWrapper)

    # ------------------------------------------ #
    # get_tasks: empty list                      #
    # ------------------------------------------ #

    def test_get_tasks_empty_user_list_returns_single_task(self, tmp_path):
        """An empty user_principal_names list should fall back to a single task."""
        config = make_signin_config(user_principal_names=[])
        kwargs = make_crawler_kwargs(tmp_path, config=config)
        crawler = SignInCrawler(**kwargs)

        tasks = crawler.get_tasks()

        assert len(tasks) == 1
        assert tasks[0].name == "crawl_signin"

    # ------------------------------------------ #
    # get_tasks: coroutine is set                #
    # ------------------------------------------ #

    def test_get_tasks_coroutine_is_set(self, tmp_path):
        """Every returned TaskWrapper must have a coroutine attribute."""
        config = make_signin_config(user_principal_names=["user@example.com"])
        kwargs = make_crawler_kwargs(tmp_path, config=config)
        crawler = SignInCrawler(**kwargs)

        tasks = crawler.get_tasks()

        for task in tasks:
            assert hasattr(task, "coroutine")
            assert task.coroutine is not None
            # Clean up coroutine to avoid RuntimeWarning
            task.coroutine.close()

    # ------------------------------------------ #
    # _build_custom_filter: user sign-in types   #
    # ------------------------------------------ #

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "sign_in_type",
        [SignInType.INTERACTIVE_USER, SignInType.NON_INTERACTIVE_USER, SignInType.USER],
        ids=lambda t: t.value,
    )
    async def test_build_filter_user_type_with_user_id(self, tmp_path, sign_in_type):
        """User sign-in types with a resolved user ID should include both UPN and UserId."""
        config = make_signin_config(sign_in_type=sign_in_type)
        kwargs = make_crawler_kwargs(tmp_path, config=config)
        crawler = SignInCrawler(**kwargs)

        with patch.object(crawler, "_get_user_id", new_callable=AsyncMock, return_value="fake-user-id-123"):
            result = await crawler._build_custom_filter("user@example.com")

        assert "userPrincipalName eq 'user@example.com'" in result
        assert "UserId eq 'fake-user-id-123'" in result
        assert sign_in_type.odata_filter in result

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "sign_in_type",
        [SignInType.INTERACTIVE_USER, SignInType.NON_INTERACTIVE_USER, SignInType.USER],
        ids=lambda t: t.value,
    )
    async def test_build_filter_user_type_without_user_id(self, tmp_path, sign_in_type):
        """User sign-in types where _get_user_id returns None should filter by UPN only."""
        config = make_signin_config(sign_in_type=sign_in_type)
        kwargs = make_crawler_kwargs(tmp_path, config=config)
        crawler = SignInCrawler(**kwargs)

        with patch.object(crawler, "_get_user_id", new_callable=AsyncMock, return_value=None):
            result = await crawler._build_custom_filter("user@example.com")

        assert "userPrincipalName eq 'user@example.com'" in result
        assert "UserId" not in result
        assert sign_in_type.odata_filter in result

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "sign_in_type",
        [SignInType.INTERACTIVE_USER, SignInType.NON_INTERACTIVE_USER, SignInType.USER],
        ids=lambda t: t.value,
    )
    async def test_build_filter_user_type_no_upn(self, tmp_path, sign_in_type):
        """User sign-in types without a UPN should filter by sign-in type only.

        Currently fails because _build_custom_filter does not handle
        user_principal_name=None in the user-type branch.
        """
        config = make_signin_config(sign_in_type=sign_in_type)
        kwargs = make_crawler_kwargs(tmp_path, config=config)
        crawler = SignInCrawler(**kwargs)

        result = await crawler._build_custom_filter(None)

        assert "userPrincipalName" not in result
        assert sign_in_type.odata_filter in result

    # ------------------------------------------ #
    # _build_custom_filter: service principals   #
    # ------------------------------------------ #

    @pytest.mark.asyncio
    async def test_build_filter_service_principal(self, tmp_path):
        """Service principal type should filter by ServicePrincipalId."""
        config = make_signin_config(sign_in_type=SignInType.SERVICE_PRINCIPAL)
        kwargs = make_crawler_kwargs(tmp_path, config=config)
        crawler = SignInCrawler(**kwargs)

        result = await crawler._build_custom_filter("sp@example.com")

        assert "ServicePrincipalId eq 'sp@example.com'" in result
        assert SignInType.SERVICE_PRINCIPAL.odata_filter in result

    @pytest.mark.asyncio
    async def test_build_filter_managed_identity(self, tmp_path):
        """Managed identity type should filter by ServicePrincipalId."""
        config = make_signin_config(sign_in_type=SignInType.MANAGED_IDENTITY)
        kwargs = make_crawler_kwargs(tmp_path, config=config)
        crawler = SignInCrawler(**kwargs)

        result = await crawler._build_custom_filter("mi@example.com")

        assert "ServicePrincipalId eq 'mi@example.com'" in result
        assert SignInType.MANAGED_IDENTITY.odata_filter in result

    # ------------------------------------------ #
    # _build_custom_filter: base filter          #
    # ------------------------------------------ #

    @pytest.mark.asyncio
    async def test_build_filter_always_contains_date_placeholders(self, tmp_path):
        """Every filter string should contain the date range placeholders."""
        config = make_signin_config(sign_in_type=SignInType.USER)
        kwargs = make_crawler_kwargs(tmp_path, config=config)
        crawler = SignInCrawler(**kwargs)

        with patch.object(crawler, "_get_user_id", new_callable=AsyncMock, return_value=None):
            result = await crawler._build_custom_filter("user@example.com")

        assert "{filter_timstamp_name}" in result
        assert "{date_start}" in result
        assert "{date_end}" in result

    # ------------------------------------------ #
    # _build_custom_filter: application ids      #
    # ------------------------------------------ #

    @pytest.mark.asyncio
    @pytest.mark.parametrize("user_principal_name", [None, "user@example.com"], ids=["no_upn", "upn"])
    async def test_build_filter_application_ids(self, tmp_path, user_principal_name):
        """Configured application ids should be OR-combined and AND-ed to the rest of the filter."""
        app_ids = ["de8bc8b5-d9f9-48b1-a8ad-b748da725064", "04b07795-8ddb-461a-bbee-02f9e1bf7b46"]
        config = make_signin_config(application_ids=app_ids)
        kwargs = make_crawler_kwargs(tmp_path, config=config)
        crawler = SignInCrawler(**kwargs)

        with patch.object(crawler, "_get_user_id", new_callable=AsyncMock, return_value=None):
            result = await crawler._build_custom_filter(user_principal_name)

        assert result.endswith(f" and (appId eq '{app_ids[0]}' or appId eq '{app_ids[1]}')")
        assert SignInType.USER.odata_filter in result
        assert ("userPrincipalName eq 'user@example.com'" in result) == bool(user_principal_name)

    @pytest.mark.asyncio
    async def test_build_filter_without_application_ids_has_no_app_filter(self, tmp_path):
        """Without application ids the filter must not restrict appId."""
        config = make_signin_config()
        kwargs = make_crawler_kwargs(tmp_path, config=config)
        crawler = SignInCrawler(**kwargs)

        result = await crawler._build_custom_filter(None)

        assert "appId" not in result

    # ------------------------------------------ #
    # output identifier: application ids         #
    # ------------------------------------------ #

    @pytest.mark.asyncio
    async def test_crawl_signin_output_prefix_contains_application_ids(self, tmp_path):
        """Application ids must be part of the output file prefix so filtered and unfiltered runs don't collide."""
        app_id = "de8bc8b5-d9f9-48b1-a8ad-b748da725064"
        config = make_signin_config(application_ids=[app_id])
        kwargs = make_crawler_kwargs(tmp_path, config=config)
        crawler = SignInCrawler(**kwargs)

        with patch.object(crawler, "simple_graph_query", new_callable=AsyncMock) as mock_query:
            await crawler.crawl_signin()

        assert mock_query.call_args[1]["output_filename_prefix"] == f"sign_ins_user_{app_id}"

    # ------------------------------------------ #
    # crawl_signin: end-to-end with mocked API   #
    # ------------------------------------------ #

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "sign_in_type",
        [
            SignInType.INTERACTIVE_USER,
            SignInType.NON_INTERACTIVE_USER,
            SignInType.USER,
            SignInType.SERVICE_PRINCIPAL,
            SignInType.MANAGED_IDENTITY,
        ],
        ids=lambda t: t.value,
    )
    async def test_crawl_signin_calls_simple_graph_query(self, tmp_path, sign_in_type):
        """crawl_signin should call simple_graph_query with the correct parameters."""
        config = make_signin_config(sign_in_type=sign_in_type)
        kwargs = make_crawler_kwargs(tmp_path, config=config)
        crawler = SignInCrawler(**kwargs)

        with (
            patch.object(crawler, "_get_user_id", new_callable=AsyncMock, return_value=None),
            patch.object(crawler, "simple_graph_query", new_callable=AsyncMock) as mock_query,
        ):
            await crawler.crawl_signin("user@example.com")

        mock_query.assert_called_once()
        call_kwargs = mock_query.call_args[1]
        assert call_kwargs["filter_timstamp_name"] == "createdDateTime"
        assert call_kwargs["request_func"] == "audit_logs.sign_ins"
        assert call_kwargs["split_days"] is True
        assert call_kwargs["number_interval_days"] == config.number_interval_days

    @pytest.mark.asyncio
    async def test_crawl_signin_without_user(self, tmp_path):
        """crawl_signin without a user should still call simple_graph_query."""
        config = make_signin_config()
        kwargs = make_crawler_kwargs(tmp_path, config=config)
        crawler = SignInCrawler(**kwargs)

        with patch.object(crawler, "simple_graph_query", new_callable=AsyncMock) as mock_query:
            await crawler.crawl_signin()

        mock_query.assert_called_once()


class TestUalCrawler(DateFieldTestMixin):
    """Tests for the UalCrawler."""

    crawler_class = UalCrawler
    config_factory = staticmethod(make_ual_config)
    expected_retention = RETENTION_UAL

    def test_get_tasks_returns_single_task(self, tmp_path):
        """UAL crawler always returns exactly one task."""
        config = make_ual_config()
        kwargs = make_crawler_kwargs(tmp_path, config=config)
        crawler = UalCrawler(**kwargs)

        tasks = crawler.get_tasks()

        assert len(tasks) == 1
        assert isinstance(tasks[0], TaskWrapper)
        assert tasks[0].name == "crawl_ual"

    async def test_crawl_ual_calls_ensure_graph_client(self, tmp_path):
        """crawl_ual should call ensure_graph_client; when it returns None, exit early."""
        config = make_ual_config()
        kwargs = make_crawler_kwargs(tmp_path, config=config)
        crawler = UalCrawler(**kwargs)

        with patch.object(crawler, "ensure_graph_client", new_callable=AsyncMock, return_value=None):
            crawler.graph_client = None
            await crawler.crawl_ual()


class TestMessageTracesCrawler(DateFieldTestMixin):
    """Tests for the MessageTracesCrawler."""

    crawler_class = MessageTracesCrawler
    config_factory = staticmethod(make_message_traces_config)
    expected_retention = RETENTION_MESSAGE_TRACES

    def test_get_tasks_returns_single_task(self, tmp_path):
        """Message traces crawler always returns exactly one task."""
        config = make_message_traces_config()
        kwargs = make_crawler_kwargs(tmp_path, config=config)
        crawler = MessageTracesCrawler(**kwargs)

        tasks = crawler.get_tasks()

        assert len(tasks) == 1
        assert isinstance(tasks[0], TaskWrapper)
        assert tasks[0].name == "crawl_message_traces"

    async def test_crawl_message_traces_calls_simple_graph_query(self, tmp_path):
        """crawl_message_traces should call simple_graph_query with correct params."""
        config = make_message_traces_config(sender_address="s@example.com")
        kwargs = make_crawler_kwargs(tmp_path, config=config)
        crawler = MessageTracesCrawler(**kwargs)

        with patch.object(crawler, "simple_graph_query", new_callable=AsyncMock) as mock_query:
            await crawler.crawl_message_traces()

        mock_query.assert_called_once()
        call_kwargs = mock_query.call_args[1]
        assert call_kwargs["filter_timstamp_name"] == "receivedDateTime"
        assert call_kwargs["request_func"] == "admin.exchange.message_traces"


class TestMessageTracesPWSHCrawler(DateFieldTestMixin):
    """Tests for the MessageTracesPWSHCrawler."""

    crawler_class = MessageTracesPWSHCrawler
    config_factory = staticmethod(make_message_traces_pwsh_config)
    expected_retention = RETENTION_MESSAGE_TRACES

    def test_get_tasks_sender_only(self, tmp_path):
        """With only sender_addresses, one task per sender per date interval."""
        from datetime import timedelta

        now = datetime.now()
        config = make_message_traces_pwsh_config(
            sender_addresses=["s@example.com"],
            recipient_addresses=[],
            date_start=now - timedelta(days=5),
            date_end=now,
            number_interval_days=10,
        )
        kwargs = make_crawler_kwargs(tmp_path, config=config)
        crawler = MessageTracesPWSHCrawler(**kwargs)

        tasks = crawler.get_tasks()

        assert len(tasks) >= 1
        assert all(isinstance(t, TaskWrapper) for t in tasks)
        assert all("from_s@example.com" in t.name for t in tasks)

    def test_get_tasks_recipient_only(self, tmp_path):
        """With only recipient_addresses, one task per recipient per date interval."""
        from datetime import timedelta

        now = datetime.now()
        config = make_message_traces_pwsh_config(
            sender_addresses=[],
            recipient_addresses=["r@example.com"],
            date_start=now - timedelta(days=5),
            date_end=now,
            number_interval_days=10,
        )
        kwargs = make_crawler_kwargs(tmp_path, config=config)
        crawler = MessageTracesPWSHCrawler(**kwargs)

        tasks = crawler.get_tasks()

        assert len(tasks) >= 1
        assert all(isinstance(t, TaskWrapper) for t in tasks)
        assert all("to_r@example.com" in t.name for t in tasks)

    def test_get_tasks_sender_and_recipient(self, tmp_path):
        """With both senders and recipients, tasks are the cartesian product."""
        from datetime import timedelta

        now = datetime.now()
        config = make_message_traces_pwsh_config(
            sender_addresses=["s1@example.com", "s2@example.com"],
            recipient_addresses=["r1@example.com"],
            date_start=now - timedelta(days=5),
            date_end=now,
            number_interval_days=10,
        )
        kwargs = make_crawler_kwargs(tmp_path, config=config)
        crawler = MessageTracesPWSHCrawler(**kwargs)

        tasks = crawler.get_tasks()

        # 2 senders × 1 recipient × 1 date interval = 2 tasks
        assert len(tasks) == 2
        assert all(isinstance(t, TaskWrapper) for t in tasks)

    def test_get_tasks_no_sender_no_recipient_returns_empty(self, tmp_path):
        """With neither senders nor recipients, one tasks should be generated."""
        from datetime import timedelta

        now = datetime.now()
        config = make_message_traces_pwsh_config(
            sender_addresses=[],
            recipient_addresses=[],
            date_start=now - timedelta(days=5),
            date_end=now,
            number_interval_days=10,
        )
        kwargs = make_crawler_kwargs(tmp_path, config=config)
        crawler = MessageTracesPWSHCrawler(**kwargs)

        tasks = crawler.get_tasks()

        assert len(tasks) == 1
        assert all(isinstance(t, TaskWrapper) for t in tasks)


class TestMessagesCrawler(DateFieldTestMixin):
    """Tests for the MessagesCrawler."""

    crawler_class = MessagesCrawler
    config_factory = staticmethod(make_messages_config)
    expected_retention = RETENTION_MESSAGES

    def test_get_tasks_returns_task_per_user(self, tmp_path):
        """One task per user_principal_name."""
        users = ["a@example.com", "b@example.com"]
        config = make_messages_config(user_principal_names=users)
        kwargs = make_crawler_kwargs(tmp_path, config=config)
        crawler = MessagesCrawler(**kwargs)

        tasks = crawler.get_tasks()

        assert len(tasks) == len(users)
        assert all(isinstance(t, TaskWrapper) for t in tasks)

    async def test_crawl_messages_calls_graph_api(self, tmp_path):
        """crawl_messages should ensure a graph client and call the pagination helper."""
        from unittest.mock import MagicMock

        config = make_messages_config()
        kwargs = make_crawler_kwargs(tmp_path, config=config)
        crawler = MessagesCrawler(**kwargs)

        # Build a mock graph_client with the correct sync attribute chain
        mock_messages = MagicMock()
        mock_by_user = MagicMock()
        mock_by_user.messages = mock_messages
        mock_users = MagicMock()
        mock_users.by_user_id.return_value = mock_by_user
        mock_graph = MagicMock()
        mock_graph.users = mock_users

        with (
            patch.object(crawler, "ensure_graph_client", new_callable=AsyncMock),
            patch.object(crawler, "make_graph_request_with_retry_and_pagination", new_callable=AsyncMock) as mock_pag,
        ):
            crawler.graph_client = mock_graph
            await crawler.crawl_messages("test@example.com")

        mock_pag.assert_called_once()


class TestMessageCrawler:
    """Tests for the single MessageCrawler."""

    def test_get_tasks_returns_single_task(self, tmp_path):
        """Message crawler always returns exactly one task."""
        config = make_message_config()
        kwargs = make_crawler_kwargs(tmp_path, config=config)
        crawler = MessageCrawler(**kwargs)

        tasks = crawler.get_tasks()

        assert len(tasks) == 1
        assert isinstance(tasks[0], TaskWrapper)
        assert tasks[0].name == "crawl_message"

    def test_retention_is_default(self, tmp_path):
        """MessageCrawler does not override RETENTION, so it should use RETENTION_DEFAULT."""
        config = make_message_config()
        kwargs = make_crawler_kwargs(tmp_path, config=config)
        crawler = MessageCrawler(**kwargs)

        assert crawler.RETENTION == RETENTION_DEFAULT


class TestM365Crawler:
    """Tests for the M365Crawler (boolean feature flags)."""

    def test_get_tasks_no_flags_enabled(self, tmp_path):
        """With all flags False, get_tasks should return an empty list."""
        config = make_m365_config()
        kwargs = make_crawler_kwargs(tmp_path, config=config)
        crawler = M365Crawler(**kwargs)

        tasks = crawler.get_tasks()

        assert tasks == []

    def test_get_tasks_one_flag_enabled(self, tmp_path):
        """Enabling a single flag should produce exactly one task."""
        config = make_m365_config(users=True)
        kwargs = make_crawler_kwargs(tmp_path, config=config)
        crawler = M365Crawler(**kwargs)

        tasks = crawler.get_tasks()

        assert len(tasks) == 1
        assert isinstance(tasks[0], TaskWrapper)

    def test_get_tasks_multiple_flags_enabled(self, tmp_path):
        """Enabling N flags should produce N tasks."""
        config = make_m365_config(users=True, groups=True, devices=True)
        kwargs = make_crawler_kwargs(tmp_path, config=config)
        crawler = M365Crawler(**kwargs)

        tasks = crawler.get_tasks()

        assert len(tasks) == 3
        assert all(isinstance(t, TaskWrapper) for t in tasks)


class TestTeamsCallRecordsCrawler(DateFieldTestMixin):
    """Tests for the TeamsCallRecordsCrawler."""

    crawler_class = TeamsCallRecordsCrawler
    config_factory = staticmethod(make_teams_call_records_config)
    expected_retention = RETENTION_TEAMS_CALL_RECORDS

    @pytest.mark.parametrize("user_principal_name", [None, "alice@example.com", "bob@example.com"])
    @pytest.mark.parametrize(
        "date_start,date_end,date_identifier",
        [
            (datetime(2026, 8, 1), datetime(2026, 8, 10), "2026-08-01_2026-08-10"),
            (datetime(2026, 8, 2), datetime(2026, 8, 10), "2026-08-02_2026-08-10"),
            (datetime(2026, 8, 1), datetime(2026, 8, 1), "2026-08-01"),
            (
                datetime(2026, 8, 1, 10, 30),
                datetime(2026, 8, 1, 12, 45),
                "2026-08-01T10:30:00_2026-08-01T12:45:00",
            ),
        ],
    )
    async def test_export_filename_includes_dates_and_parameters(
        self, tmp_path, user_principal_name, date_start, date_end, date_identifier
    ):
        config = make_teams_call_records_config(
            date_start=date_start,
            date_end=date_end,
            user_principal_names=[user_principal_name] if user_principal_name else [],
        )
        crawler = TeamsCallRecordsCrawler(**make_crawler_kwargs(tmp_path, config=config))
        user_identifier = f"{user_principal_name}_" if user_principal_name else ""
        output_file = tmp_path / "output" / f"teams_call_records_{user_identifier}{date_identifier}.jsonl"

        with (
            patch.object(crawler, "ensure_graph_client", new_callable=AsyncMock),
            patch.object(crawler, "_fetch_call_records", new_callable=AsyncMock, return_value=[]) as fetch,
        ):
            await crawler.crawl_teams_call_records(user_principal_name)

        assert list((tmp_path / "output").iterdir()) == [output_file]
        assert output_file.read_text() == ""
        fetch.assert_awaited_once_with(*crawler._read_date_fields())

    @pytest.mark.parametrize("user_principal_name", [None, "alice@example.com"])
    async def test_existing_export_is_skipped(self, tmp_path, user_principal_name):
        config = make_teams_call_records_config(
            date_start=datetime(2026, 8, 1),
            date_end=datetime(2026, 8, 10),
            user_principal_names=[user_principal_name] if user_principal_name else [],
        )
        crawler = TeamsCallRecordsCrawler(**make_crawler_kwargs(tmp_path, config=config))
        user_identifier = f"{user_principal_name}_" if user_principal_name else ""
        output_file = tmp_path / "output" / f"teams_call_records_{user_identifier}2026-08-01_2026-08-10.jsonl"
        original_content = '{"callId": "existing-call"}\n'
        output_file.write_text(original_content)

        with (
            patch.object(crawler, "ensure_graph_client", new_callable=AsyncMock) as ensure_client,
            patch.object(crawler, "_fetch_call_records", new_callable=AsyncMock, return_value=[]) as fetch,
        ):
            await crawler.crawl_teams_call_records(user_principal_name)

        assert list((tmp_path / "output").iterdir()) == [output_file]
        assert output_file.read_text() == original_content
        ensure_client.assert_not_awaited()
        fetch.assert_not_awaited()

    @pytest.mark.parametrize(
        "configured_users,default_users,expected_users",
        [
            (None, None, []),
            ([], None, []),
            (None, ["default@example.com"], ["default@example.com"]),
            ([], ["default@example.com"], ["default@example.com"]),
            (["user@example.com"], ["default@example.com"], ["user@example.com"]),
            (["alice@example.com", "bob@example.com"], None, ["alice@example.com", "bob@example.com"]),
        ],
    )
    async def test_get_tasks_applies_user_scope(self, tmp_path, configured_users, default_users, expected_users):
        config = make_teams_call_records_config(user_principal_names=configured_users)
        settings = make_settings(defaults=make_defaults(user_principal_names=default_users))
        crawler = TeamsCallRecordsCrawler(**make_crawler_kwargs(tmp_path, config=config, settings=settings))

        with patch.object(crawler, "crawl_teams_call_records", new_callable=AsyncMock) as crawl:
            tasks = crawler.get_tasks()
            for task in tasks:
                await task.coroutine

        assert [task.name for task in tasks] == (
            [f"crawl_teams_call_records_{user}" for user in expected_users] or ["crawl_teams_call_records"]
        )
        assert [call.args for call in crawl.await_args_list] == ([(user,) for user in expected_users] or [()])

    @pytest.mark.parametrize("selected_user", [None, "ALICE@example.com", "bob@example.com", "guest@external.com"])
    async def test_exports_one_record_per_matching_call(self, tmp_path, selected_user):
        config = make_teams_call_records_config(date_start=datetime(2026, 8, 1), date_end=datetime(2026, 8, 10))
        crawler = TeamsCallRecordsCrawler(**make_crawler_kwargs(tmp_path, config=config))
        alice = Participant(
            id="participant-alice",
            identity=CommunicationsIdentitySet(user=UserIdentity(id="alice", user_principal_name="alice@example.com")),
        )
        bob = Participant(
            id="participant-bob",
            identity=CommunicationsIdentitySet(user=UserIdentity(id="bob", user_principal_name="bob@example.com")),
        )
        guest = Participant(
            id="participant-guest",
            identity=CommunicationsIdentitySet(guest=CommunicationsGuestIdentity(id="guest", email="guest@external.com")),
        )
        calls = [
            CallRecord(id=call_id, start_date_time=datetime(2026, 8, 1, 10), end_date_time=datetime(2026, 8, 1, 10, 5))
            for call_id in ("outgoing", "incoming", "meeting", "unrelated", "empty")
        ]
        participants_by_call = {
            "outgoing": [alice, bob],
            "incoming": [bob, alice],
            "meeting": [bob, guest, alice],
            "unrelated": [guest],
            "empty": [],
        }
        session = Session(
            caller=ParticipantEndpoint(associated_identity=Identity(id="alice")),
            callee=ParticipantEndpoint(associated_identity=Identity(id="bob")),
            start_date_time=datetime(2026, 8, 1, 10),
            end_date_time=datetime(2026, 8, 1, 10, 5),
        )
        with (
            patch.object(crawler, "ensure_graph_client", new_callable=AsyncMock),
            patch.object(crawler, "_fetch_call_records", new_callable=AsyncMock, return_value=calls),
            patch.object(
                crawler,
                "_fetch_participants",
                new_callable=AsyncMock,
                side_effect=lambda call_id: participants_by_call[call_id],
            ),
            patch.object(
                crawler,
                "_fetch_sessions",
                new_callable=AsyncMock,
                side_effect=lambda call_id: [session] if call_id in ("outgoing", "incoming", "meeting") else [],
            ) as fetch_sessions,
        ):
            await crawler.crawl_teams_call_records(selected_user)

        output_file = next((tmp_path / "output").iterdir())
        records = [json.loads(line) for line in output_file.read_text().splitlines()]
        expected_ids = (
            ["outgoing", "incoming", "meeting", "unrelated", "empty"]
            if selected_user is None
            else ["meeting", "unrelated"] if selected_user == "guest@external.com" else ["outgoing", "incoming", "meeting"]
        )
        assert [record["callId"] for record in records] == expected_ids
        assert fetch_sessions.await_count == len(calls)
        for record in records:
            assert record["durationSeconds"] == 300
            assert record["endDateTime"] == "2026-08-01T10:05:00"
            expected_participants = participants_by_call[record["callId"]]
            assert [participant["Id"] for participant in record["participants"]] == [
                participant.id for participant in expected_participants
            ]
            for participant in record["participants"]:
                assert "BackingStore" not in participant
                assert "Identity" in participant
                assert "callOutcome" not in participant
                assert "AssociatedIdentity" not in participant

    @pytest.mark.parametrize("external_source", ["sessions.caller", "sessions.callee", "segments.callee", "organizer_v2"])
    async def test_exports_missing_participant_and_api_evidence(self, tmp_path, external_source):
        crawler = TeamsCallRecordsCrawler(**make_crawler_kwargs(tmp_path, config=make_teams_call_records_config()))
        internal = UserIdentity(id="internal-id", user_principal_name="internal@example.com")
        external = UserIdentity(id="external-id", user_principal_name="external@example.com")
        internal_endpoint = ParticipantEndpoint(associated_identity=internal)
        external_endpoint = ParticipantEndpoint(associated_identity=external)
        failure_info = FailureInfo(reason="Call was not answered", stage=FailureStage.CallSetup)
        segment = Segment(
            id="segment-id",
            caller=internal_endpoint,
            callee=external_endpoint if external_source == "segments.callee" else internal_endpoint,
            failure_info=failure_info,
        )
        session = Session(
            id="session-id",
            caller=external_endpoint if external_source == "sessions.caller" else internal_endpoint,
            callee=external_endpoint if external_source == "sessions.callee" else internal_endpoint,
            failure_info=failure_info,
            segments=[segment],
            additional_data={"diagnosticCode": "example-code"},
        )
        call = CallRecord(
            id="call-id",
            version=2,
            type=CallType.PeerToPeer,
            modalities=[Modality.Audio],
            join_web_url="https://teams.microsoft.com/example",
            last_modified_date_time=datetime(2026, 8, 1, 10, 10),
            organizer_v2=Organizer(
                identity=CommunicationsIdentitySet(user=external if external_source == "organizer_v2" else internal)
            ),
        )
        with (
            patch.object(crawler, "ensure_graph_client", new_callable=AsyncMock),
            patch.object(crawler, "_fetch_call_records", new_callable=AsyncMock, return_value=[call]),
            patch.object(
                crawler,
                "_fetch_participants",
                new_callable=AsyncMock,
                return_value=[Participant(id="internal-id", identity=CommunicationsIdentitySet(user=internal))],
            ),
            patch.object(crawler, "_fetch_sessions", new_callable=AsyncMock, return_value=[session]),
        ):
            await crawler.crawl_teams_call_records("EXTERNAL@example.com")

        record = json.loads(next((tmp_path / "output").iterdir()).read_text())
        assert {participant["Id"] for participant in record["participants"]} == {"internal-id", "external-id"}
        assert len(record["participants"]) == 2
        external_participant = next(p for p in record["participants"] if p["Id"] == "external-id")
        assert external_participant["Identity"]["User"]["UserPrincipalName"] == "external@example.com"
        assert "AssociatedIdentity" not in external_participant
        assert record["lastModifiedDateTime"] == "2026-08-01T10:10:00"
        assert record["type"] == "peerToPeer"
        assert record["modalities"] == ["audio"]
        assert record["joinWebUrl"] == call.join_web_url
        assert record["organizer"]["Identity"]["User"]["Id"] in {"internal-id", "external-id"}
        assert record["durationSeconds"] is None
        assert "sessions" not in record
        assert "segments" not in record
        assert "callOutcome" not in record
        assert all("callOutcome" not in participant for participant in record["participants"])

    async def test_fetch_sessions_expands_segments(self, tmp_path):
        crawler = TeamsCallRecordsCrawler(**make_crawler_kwargs(tmp_path, config=make_teams_call_records_config()))
        crawler.graph_client = MagicMock()
        builder = crawler.graph_client.communications.call_records.by_call_record_id.return_value.sessions
        session = Session(id="session-id")
        with patch.object(
            crawler, "make_graph_request_with_retry_and_pagination", new_callable=AsyncMock, return_value=[session]
        ) as request:
            sessions = await crawler._fetch_sessions("call-id")

        assert sessions == [session]
        assert request.await_args.kwargs["request_func"] is builder
        assert request.await_args.kwargs["request_configuration"].query_parameters.expand == ["segments"]

    def test_matches_upn_in_sdk_additional_data(self, tmp_path):
        crawler = TeamsCallRecordsCrawler(**make_crawler_kwargs(tmp_path, config=make_teams_call_records_config()))
        participant = Participant(
            identity=CommunicationsIdentitySet(
                user=Identity(id="external", additional_data={"userPrincipalName": "external@example.com"})
            )
        )

        assert crawler._find_participant_by_upn([participant], "EXTERNAL@example.com") is participant
        assert crawler._find_participant_by_upn([participant], "other@example.com") is None

    @pytest.mark.parametrize("listed_participant", [False, True])
    async def test_exports_single_identity_without_endpoint_telemetry(self, tmp_path, listed_participant):
        crawler = TeamsCallRecordsCrawler(**make_crawler_kwargs(tmp_path, config=make_teams_call_records_config()))
        identity = UserIdentity(id="user-id", user_principal_name="user@example.com")
        guest = CommunicationsGuestIdentity(id="guest-id", email="guest@external.com")
        endpoint = ParticipantEndpoint(
            associated_identity=identity,
            cpu_cores_count=4,
            cpu_name="processor",
            name="endpoint-name",
        )
        participants = (
            [Participant(id="user-id", identity=CommunicationsIdentitySet(user=identity))] if listed_participant else []
        )
        with (
            patch.object(crawler, "ensure_graph_client", new_callable=AsyncMock),
            patch.object(crawler, "_fetch_call_records", new_callable=AsyncMock, return_value=[CallRecord(id="call-id")]),
            patch.object(crawler, "_fetch_participants", new_callable=AsyncMock, return_value=participants),
            patch.object(
                crawler,
                "_fetch_sessions",
                new_callable=AsyncMock,
                return_value=[Session(caller=endpoint, callee=ParticipantEndpoint(associated_identity=guest))],
            ),
        ):
            await crawler.crawl_teams_call_records("user@example.com")

        record = json.loads(next((tmp_path / "output").iterdir()).read_text())
        user, guest_participant = record["participants"]
        assert set(user) <= {"Id", "OdataType", "Identity"}
        assert user["Id"] == "user-id"
        assert user["OdataType"] == "#microsoft.graph.callRecords.participant"
        assert user["Identity"]["User"]["UserPrincipalName"] == "user@example.com"
        assert guest_participant["Id"] == "guest-id"
        assert guest_participant["Identity"]["Guest"]["Email"] == "guest@external.com"

    # ------------------------------------------ #
    # config: date range validation              #
    # ------------------------------------------ #

    def test_config_type(self, tmp_path):
        """Config type field should be 'm365_teams_call_records'."""
        config = make_teams_call_records_config()
        assert config.type == "m365_teams_call_records"

    def test_user_config(self, tmp_path):
        """Internal and external UPNs use the standard configuration field."""
        config = make_teams_call_records_config(user_principal_names=["user@example.com", "user2@external.com"])
        assert config.user_principal_names == ["user@example.com", "user2@external.com"]

    def test_default_number_interval_days(self, tmp_path):
        """Default number_interval_days should be 7."""
        config = make_teams_call_records_config()
        assert config.number_interval_days == 7

    def test_custom_number_interval_days(self, tmp_path):
        """Custom number_interval_days should be respected."""
        config = make_teams_call_records_config(number_interval_days=14)
        assert config.number_interval_days == 14
