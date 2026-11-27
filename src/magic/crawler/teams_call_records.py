#!/usr/bin/env python
# -*- coding: utf-8 -*-

# -------------------------------------------------- #
# METADATA                                           #
# -------------------------------------------------- #
__author__ = "Alexander Goedeke"
__version__ = "0.5.2"


# -------------------------------------------------- #
# IMPORTS                                           #
# -------------------------------------------------- #
import os
from typing import List, Optional
from datetime import datetime
from kiota_abstractions.base_request_configuration import RequestConfiguration
from msgraph_beta.generated.communications.call_records.item.sessions.sessions_request_builder import SessionsRequestBuilder
from msgraph_beta.generated.models.call_records.endpoint import Endpoint
from msgraph_beta.generated.models.call_records.participant import Participant
from msgraph_beta.generated.models.call_records.participant_base import ParticipantBase
from msgraph_beta.generated.models.call_records.participant_endpoint import ParticipantEndpoint
from msgraph_beta.generated.models.call_records.session import Session
from msgraph_beta.generated.models.communications_identity_set import CommunicationsIdentitySet
from msgraph_beta.generated.models.identity import Identity
from ..interfaces.crawler import BaseCrawler
from ..helpers.utils import TaskWrapper, custom_serializer, date_string_in_file_identifier, write_json_to_file
from ..helpers.registry import register_crawler
from ..helpers.permissions import require_permissions, ServicePrincipalType
from ..helpers.config import RETENTION_TEAMS_CALL_RECORDS


@register_crawler(name="m365_teams_call_records")
class TeamsCallRecordsCrawler(BaseCrawler):

    task_prefix: str = "crawl"
    OUTPUT_FILE_SUFFIX = ".jsonl"
    RETENTION = RETENTION_TEAMS_CALL_RECORDS
    IDENTITY_SET_KEYS = {
        "#microsoft.graph.communicationsGuestIdentity": "guest",
        "#microsoft.graph.communicationsPhoneIdentity": "phone",
        "#microsoft.graph.communicationsApplicationIdentity": "application",
        "#microsoft.graph.communicationsApplicationInstanceIdentity": "application_instance",
        "#microsoft.graph.communicationsEncryptedIdentity": "encrypted",
        "#microsoft.graph.azureCommunicationServicesUserIdentity": "azure_communication_services_user",
    }

    def __init__(self, **kwargs):
        super().__init__(**kwargs, logger=__name__)

    def get_tasks(self) -> List[TaskWrapper]:
        tasks = []
        user_principal_names = self.config.user_principal_names or self.settings.defaults.user_principal_names

        if user_principal_names:
            for user_principal_name in user_principal_names:
                tasks.append(
                    TaskWrapper(
                        name=f"crawl_teams_call_records_{user_principal_name}",
                        coroutine=self.crawl_teams_call_records(user_principal_name),
                    )
                )
        else:
            tasks.append(
                TaskWrapper(
                    name="crawl_teams_call_records",
                    coroutine=self.crawl_teams_call_records(),
                )
            )

        return tasks

    def _get_output_file_path(
        self, date_start: datetime, date_end: datetime, user_principal_name: Optional[str] = None
    ) -> str:
        date_start_identifier, date_end_identifier = date_string_in_file_identifier(date_start, date_end)
        output_filename = self.create_search_identifier(
            "teams_call_records", user_principal_name, date_start_identifier, date_end_identifier
        )
        return os.path.join(self.output_dir, f"{output_filename}{self.OUTPUT_FILE_SUFFIX}")

    @require_permissions([(ServicePrincipalType.GRAPH_API, "CallRecords.Read.All")])
    async def crawl_teams_call_records(self, user_principal_name: Optional[str] = None) -> None:
        """Export all calls, optionally restricted to an internal or external participant."""
        
        date_start, date_end = self._read_date_fields()
        
        self.logger.info(
            f"Get Teams call records from {date_start} to {date_end}"
            + (f" for user '{user_principal_name}'" if user_principal_name else "")
        )

        output_file_path = self._get_output_file_path(date_start, date_end, user_principal_name)
        if self._check_output_file_exists(output_file_path):
            return

        await self.ensure_graph_client()
        
        call_records = await self._fetch_call_records(date_start, date_end)
        
        with open(output_file_path, 'w', encoding='utf-8') as f:
            for call_record in call_records:
                call_id = call_record.id
                
                participants = await self._fetch_participants(call_id)
                sessions = await self._fetch_sessions(call_id)
                participant_sources: List[tuple[str, ParticipantBase | Endpoint]] = [
                    ("participants_v2", participant) for participant in participants
                ]
                if call_record.organizer_v2 is not None:
                    participant_sources.append(("organizer_v2", call_record.organizer_v2))
                for session in sessions:
                    endpoints = [("sessions.caller", session.caller), ("sessions.callee", session.callee)]
                    for segment in session.segments or []:
                        endpoints.extend([("segments.caller", segment.caller), ("segments.callee", segment.callee)])
                    participant_sources.extend(
                        (source, endpoint) for source, endpoint in endpoints if isinstance(endpoint, ParticipantEndpoint)
                    )

                if user_principal_name and not self._find_participant_by_upn(
                    [participant for _, participant in participant_sources], user_principal_name
                ):
                    continue

                start = call_record.start_date_time
                end = call_record.end_date_time
                modified = call_record.last_modified_date_time
                output_record = {
                    "callId": call_id,
                    "lastModifiedDateTime": modified.isoformat() if modified else None,
                    "type": call_record.type,
                    "modalities": call_record.modalities,
                    "joinWebUrl": call_record.join_web_url,
                    "startDateTime": start.isoformat() if start else None,
                    "endDateTime": end.isoformat() if end else None,
                    "durationSeconds": (end - start).total_seconds() if start and end else None,
                    "organizer": call_record.organizer_v2,
                    "participants": self._merge_participants(participant_sources),
                    "additionalData": call_record.additional_data,
                }
                write_json_to_file(json_input=output_record, file=f)
        
        self.logger.info(f"Teams call records exported to {output_file_path}")

    async def _fetch_call_records(self, date_start: datetime, date_end: datetime) -> List:
        """Fetch call records for date range using pagination."""
        try:
            start_iso = date_start.strftime("%Y-%m-%dT%H:%M:%SZ")
            end_iso = date_end.strftime("%Y-%m-%dT%H:%M:%SZ")
            
            filter_query = f"startDateTime ge {start_iso} and startDateTime le {end_iso}"
            
            # Get the request builder and apply filter
            from msgraph_beta.generated.communications.call_records.call_records_request_builder import (
                CallRecordsRequestBuilder
            )
            
            builder = self.graph_client.communications.call_records
            query_params = CallRecordsRequestBuilder.CallRecordsRequestBuilderGetQueryParameters(
                filter=filter_query
            )
            req_config = CallRecordsRequestBuilder.CallRecordsRequestBuilderGetRequestConfiguration(
                query_parameters=query_params
            )
            
            # Use pagination-aware method, output_file_path=None returns list
            call_records = await self.make_graph_request_with_retry_and_pagination(
                output_file_path=None,
                request_func=builder,
                request_configuration=req_config
            )
            
            self.logger.debug(f"Fetched {len(call_records) if call_records else 0} call records")
            return call_records if call_records else []
            
        except Exception as e:
            self.logger.error(f"Failed to fetch call records: {e}")
            return []

    async def _fetch_participants(self, call_id: str) -> List[Participant]:
        """Fetch participants for a call record using pagination."""
        try:
            builder = self.graph_client.communications.call_records.by_call_record_id(call_id).participants_v2
            
            # Use pagination-aware method, output_file_path=None returns list
            participants = await self.make_graph_request_with_retry_and_pagination(
                output_file_path=None,
                request_func=builder
            )
            
            self.logger.debug(f"Fetched {len(participants) if participants else 0} participants for call {call_id}")
            return participants if participants else []
            
        except Exception as e:
            self.logger.warning(f"Failed to fetch participants for call {call_id}: {e}")
            return []

    async def _fetch_sessions(self, call_id: str) -> List[Session]:
        """Fetch sessions with segments for a call record using pagination."""
        try:
            builder = self.graph_client.communications.call_records.by_call_record_id(call_id).sessions
            
            query_params = SessionsRequestBuilder.SessionsRequestBuilderGetQueryParameters(expand=["segments"])
            request_configuration = RequestConfiguration(query_parameters=query_params)

            sessions = await self.make_graph_request_with_retry_and_pagination(
                output_file_path=None,
                request_func=builder,
                request_configuration=request_configuration,
            )
            
            self.logger.debug(f"Fetched {len(sessions) if sessions else 0} sessions for call {call_id}")
            return sessions if sessions else []
            
        except Exception as e:
            self.logger.warning(f"Failed to fetch sessions for call {call_id}: {e}")
            return []

    def _get_participant_identities(self, participant: ParticipantBase | Endpoint) -> List[Identity]:
        identities = []
        associated_identity = getattr(participant, "associated_identity", None)
        if associated_identity is not None:
            identities.append(associated_identity)
        identity_set = getattr(participant, "identity", None)
        for identity_type in (
            "user", "guest", "on_premises", "phone", "application", "application_instance",
            "device", "encrypted", "azure_communication_services_user",
        ):
            identity = getattr(identity_set, identity_type, None)
            if identity is not None:
                identities.append(identity)
        return identities

    def _find_participant_by_upn(
        self, participants: List[ParticipantBase | Endpoint], upn: str
    ) -> Optional[ParticipantBase | Endpoint]:
        """Find a participant by user principal name (case-insensitive)."""
        upn_lower = upn.lower()

        for participant in participants:
            for user in self._get_participant_identities(participant):
                addresses = (
                    getattr(user, "user_principal_name", None),
                    getattr(user, "email", None),
                    user.additional_data.get("userPrincipalName"),
                    user.additional_data.get("email"),
                )
                if any(isinstance(address, str) and address.lower() == upn_lower for address in addresses):
                    return participant
        return None

    def _endpoint_as_participant(self, endpoint: ParticipantEndpoint) -> Optional[dict]:
        """Convert an endpoint into the participants_v2 shape, keeping only its identity."""
        identity_set = endpoint.identity
        if endpoint.associated_identity is not None:
            identity = endpoint.associated_identity
            identity_type = self.IDENTITY_SET_KEYS.get(identity.odata_type, "user")
            identity_set = CommunicationsIdentitySet(**{identity_type: identity})
        if identity_set is None:
            return None
        return {
            "OdataType": Participant().odata_type,
            "Identity": custom_serializer(identity_set),
        }

    def _merge_participants(self, sources: List[tuple[str, ParticipantBase | Endpoint]]) -> List[dict]:
        participants = []
        by_identity_id = {}
        for source, participant in sources:
            identities = self._get_participant_identities(participant)
            identity_ids = [identity.id for identity in identities if identity.id]
            participant_id = getattr(participant, "id", None)
            if participant_id:
                identity_ids.append(participant_id)
            keys = [identity_id.lower() for identity_id in identity_ids]
            existing = next((by_identity_id[key] for key in keys if key in by_identity_id), None)
            if isinstance(participant, ParticipantEndpoint):
                # Endpoints only recover participants missing from participants_v2/organizer_v2;
                # their device telemetry (CPU, user agent, name, feedback) is not exported.
                if existing is not None:
                    continue
                data = self._endpoint_as_participant(participant)
                if data is None:
                    continue
            else:
                data = custom_serializer(participant)
            if existing is None:
                existing = data
                if identity_ids and "Id" not in existing:
                    existing = {"Id": identity_ids[0], **existing}
                participants.append(existing)
            else:
                for key, value in data.items():
                    existing.setdefault(key, value)
            for key in keys:
                by_identity_id[key] = existing
        return participants
