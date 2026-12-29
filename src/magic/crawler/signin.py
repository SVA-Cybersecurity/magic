#!/usr/bin/env python
# -*- coding: utf-8 -*-

# -------------------------------------------------- #
# METADATA                                           #
# -------------------------------------------------- #
__author__ = "Alexander Goedeke"
__version__ = "0.5.0"


# -------------------------------------------------- #
# IMPORTS                                            #
# -------------------------------------------------- #
from ..interfaces.crawler import BaseCrawler
from ..helpers.utils import TaskWrapper
from ..helpers.config import RETENTION_SIGN_IN
from ..helpers.registry import register_crawler
from ..helpers.permissions import require_permissions, ServicePrincipalType


@register_crawler(name="m365_signin")
class SignInCrawler(BaseCrawler):

    def __init__(self, **kwargs):
        self.RETENTION = RETENTION_SIGN_IN
        super().__init__(**kwargs, logger=__name__)

    async def _build_custom_filter(self, user_principal_name: str | None = None) -> str:
        custom_filter = await self._build_identity_filter(user_principal_name)

        if self.config.application_ids:
            application_filter = " or ".join(f"appId eq '{application_id}'" for application_id in self.config.application_ids)
            custom_filter = f"{custom_filter} and ({application_filter})"

        return custom_filter

    def _build_application_identifier(self) -> str:
        return self.create_search_identifier(sorted(str(application_id) for application_id in self.config.application_ids))

    async def _build_identity_filter(self, user_principal_name: str | None = None) -> str:
        base_filter = "({filter_timstamp_name} ge {date_start} and {filter_timstamp_name} le {date_end})"

        if not user_principal_name:
            return f"{base_filter} and {self.config.sign_in_type.odata_filter}"

        match self.config.sign_in_type.value:
            case "interactiveUser" | "nonInteractiveUser" | "user":
                user_id = None
                if user_principal_name and isinstance(user_principal_name, str):
                    user_id = await self._get_user_id(user_principal_name)
                if user_id:
                    return f"{base_filter} and {self.config.sign_in_type.odata_filter} and (userPrincipalName eq '{user_principal_name.lower()}' or UserId eq '{user_id}')"
                else:
                    self.logger.warning(
                        "Continue with a filter for only the principal name. This will not output all audit events for this user."
                    )
                    return f"{base_filter} and {self.config.sign_in_type.odata_filter} and (userPrincipalName eq '{user_principal_name.lower()}')"

            case "servicePrincipal":
                return f"{base_filter} and {self.config.sign_in_type.odata_filter} and (ServicePrincipalId eq '{user_principal_name}')"

            case "managedIdentity":
                return f"{base_filter} and {self.config.sign_in_type.odata_filter} and (ServicePrincipalId eq '{user_principal_name}')"

            case _:
                return f"{base_filter}"

    def get_tasks(self) -> list[TaskWrapper]:
        self.logger.debug(f"Get crawl_signin task with params: {self.config.model_dump()}")

        tasks = []
        if self.config.user_principal_names:
            tasks = []
            for user_principal_name in self.config.user_principal_names:
                self.logger.debug(f"Create crawl_signin tasks for user: {user_principal_name}")
                tasks.append(
                    TaskWrapper(name=f"crawl_signin_{user_principal_name}", coroutine=self.crawl_signin(user_principal_name))
                )
        else:
            self.logger.debug("Create crawl_signin task")
            tasks.append(TaskWrapper(name="crawl_signin", coroutine=self.crawl_signin()))

        return tasks

    @require_permissions([(ServicePrincipalType.GRAPH_API, "AuditLog.Read.All")])
    async def crawl_signin(self, user_principal_name: str | None = None, split_days: bool = True) -> None:

        date_start, date_end = self._read_date_fields()

        self.logger.info(
            f"Get {self.config.sign_in_type.value} sign in logs from {date_start} to {date_end}"
            + (f" for {user_principal_name}" if user_principal_name else "")
            + (
                f" and applications {', '.join(str(application_id) for application_id in self.config.application_ids)}"
                if self.config.application_ids
                else ""
            )
        )

        custom_filter = await self._build_custom_filter(user_principal_name)

        self.logger.debug(f"crawl_signin with filter {custom_filter}")

        output_filename_prefix = self.create_search_identifier(
            "sign_ins", self.config.sign_in_type.value, user_principal_name, self._build_application_identifier()
        )

        await self.simple_graph_query(
            filter_timstamp_name="createdDateTime",
            output_filename_prefix=output_filename_prefix,
            request_func="audit_logs.sign_ins",
            date_start=date_start,
            date_end=date_end,
            split_days=split_days,
            custom_filter=custom_filter,
            number_interval_days=self.config.number_interval_days,
        )
