import queue
import re
import time
from concurrent.futures import ThreadPoolExecutor

import requests
from fivetran_connector_sdk import Connector
from fivetran_connector_sdk import Operations as op

PAGE_SIZE = 1000
MAX_RETRIES = 5
MAX_WORKERS = 4  # tables fetched in parallel

# Every Aspire GET list endpoint from the Swagger spec (cloud-api.youraspire.com).
# Format: (api_path, primary_key). Composite keys use "+".
# Endpoints without $top/$skip support are listed in NON_PAGED.
# Skipped on purpose: /ObjectCodes (plain strings), /Attachments/AttachmentFileData
# (base64 file payloads), /Version/GetApiVersion, /Authorization/me.
ENDPOINTS = [
    ("/WorkTicketVisits", "WorkTicketVisitID"),
    ("/WorkTicketVisitNotes", "WorkTicketVisitNoteID"),
    ("/WorkTicketTimes", "WorkTicketTimeID"),
    ("/WorkTickets", "WorkTicketID"),
    ("/WorkTicketRevenues", "WorkTicketRevenueID"),
    ("/WorkTicketItems", "WorkTicketItemID"),
    ("/WorkTicketCanceledReasons", "WorkTicketCanceledReasonId"),
    ("/WorkersComps", "WorkersCompID"),
    ("/Vendors", "VendorID"),
    ("/Users", "UserID"),
    ("/UnitTypes", "UnitTypeID"),
    ("/TaxJurisdictions", "TaxJurisdictionID"),
    ("/TaxEntities", "TaxEntityID"),
    ("/TakeoffItems", "TakeoffItemID"),
    ("/TakeoffGroups", "TakeoffGroupID"),
    ("/Tags", "TagID"),
    ("/ServiceTypes", "ServiceTypeID"),
    ("/ServiceTypeIntegrationCodes", "ServiceTypeIntegrationCodeID"),
    ("/Services", "ServiceID"),
    ("/SalesTypes", "SalesTypeID"),
    ("/Routes", "RouteID"),
    ("/Roles", "RoleID"),
    ("/RevenueVariances", "RevenueVarianceID"),
    ("/Regions", "RegionID"),
    ("/ReceiptStatuses", "ReceiptStatusID"),
    ("/Receipts", "ReceiptID"),
    ("/ProspectRatings", "ProspectRatingID"),
    ("/PropertyTypes", "PropertyTypeID"),
    ("/PropertyStatuses", "PropertyStatusID"),
    ("/PropertyGroups", "PropertyGroupID"),
    ("/PropertyCustomFields", "PropertyCustomFieldValueID"),
    ("/PropertyCustomFieldDefinitions", "PropertyCustomFieldDefinitionID"),
    ("/PropertyContacts", "PropertyID+ContactID"),
    ("/PropertyAvailabilities", "PropertyId+DayOfWeek+StartTime"),
    ("/Properties", "PropertyID"),
    ("/PaySchedules", "PayScheduleID"),
    ("/PayRates", "PayRateID"),
    ("/PayRateOverridePayCodes", "PayRateOverridePayCodeID"),
    ("/PaymentTerms", "PaymentTermsID"),
    ("/Payments", "PaymentID"),
    ("/PaymentCategories", "PaymentCategoryID"),
    ("/PayCodes", "PayCodeID"),
    ("/OpportunityTags", "OpportunityTagID"),
    ("/OpportunityStatuses", "OpportunityStatusID"),
    ("/OpportunityServices", "OpportunityServiceID"),
    ("/OpportunityServiceKitItems", "OpportunityServiceKitItemID"),
    ("/OpportunityServiceItems", "OpportunityServiceItemID"),
    ("/OpportunityServiceGroups", "OpportunityServiceGroupID"),
    ("/OpportunityLostReasons", "OpportunityLostReasonID"),
    ("/Opportunities", "OpportunityID"),
    ("/JobStatuses", "JobStatusID"),
    ("/JobServiceSchedules", "JobServiceScheduleID"),
    ("/Jobs", "JobID"),
    ("/ItemAllocations", "ItemAllocationID"),
    ("/InvoiceTaxes", "InvoiceTaxID"),
    ("/Invoices", "InvoiceID"),
    ("/InvoiceRevenues", "InvoiceRevenueID"),
    ("/InvoiceBatches", "InvoiceBatchID"),
    ("/InvoiceArchives", "InvoiceArchiveID"),
    ("/InventoryLocations", "InventoryLocationID"),
    ("/EquipmentSizes", "EquipmentSizeID"),
    ("/EquipmentServiceTags", "EquipmentServiceTagID"),
    ("/EquipmentServiceLogs", "EquipmentServiceLogID"),
    ("/EquipmentRequestedServices", "EquipmentRequestedServiceID"),
    ("/EquipmentReadingLogs", "EquipmentReadingLogID"),
    ("/EquipmentModelServiceSchedules", "EquipmentModelServiceScheduleID"),
    ("/EquipmentModels", "EquipmentModelID"),
    ("/EquipmentManufacturers", "EquipmentManufacturerID"),
    ("/EquipmentDisposalReasons", "EquipmentDisposalReasonID"),
    ("/EquipmentCustomFields", "EquipmentCustomFieldValueID"),
    ("/EquipmentCustomFieldDefinitions", "EquipmentCustomFieldDefinitionID"),
    ("/EquipmentClasses", "EquipmentClassID"),
    ("/Equipments", "EquipmentID"),
    ("/EmployeeIncidents", "EmployeeIncidentID"),
    ("/EmployeeIncidentTypes", "EmployeeIncidentTypeID"),
    ("/DivisionIntegrationCodes", "DivisionIntegrationCodeID"),
    ("/Divisions", "DivisionID"),
    ("/Localities", "LocalityID"),
    ("/ContactTypes", "ContactTypeID"),
    ("/ContactCustomFields", "ContactCustomFieldValueID"),
    ("/ContactCustomFieldDefinitions", "ContactCustomFieldDefinitionID"),
    ("/Contacts", "ContactID"),
    ("/Companies", "CompanyID"),
    ("/ClockTimes", "ClockTimeID"),
    ("/Certifications", "CertificationID"),
    ("/CertificationTypes", "CertificationTypeID"),
    ("/CatalogItems", "CatalogItemID"),
    ("/CatalogItemCategories", "CatalogItemCategoryID"),
    ("/Budgets", "BudgetID"),
    ("/Branches", "BranchID"),
    ("/BankDeposits", "BankDepositID"),
    ("/Attachments", "AttachmentID"),
    ("/AttachmentTypes", "AttachmentTypeID"),
    ("/Addresses", "AddressID"),
    ("/ActivityContacts", "ActivityContactID"),
    ("/ActivityCommentHistories", "ActivityCommentHistoryID"),
    ("/ActivityCategories", "ActivityCategoryID"),
    ("/Activities", "ActivityID"),
]

NON_PAGED = {"/AttachmentTypes"}


def to_table_name(path):
    # "/WorkTicketVisits" -> "work_ticket_visits"
    return re.sub(r"(?<!^)(?=[A-Z])", "_", path.strip("/")).lower()


TABLES = {
    to_table_name(path): {
        "path": path,
        "primary_key": pk.split("+"),
        "paged": path not in NON_PAGED,
    }
    for path, pk in ENDPOINTS
}


def get_token(configuration):
    base = configuration["base_url"]
    resp = requests.post(
        f"{base}/Authorization",
        json={
            "clientId": configuration["client_id"],
            "secret": configuration["client_secret"],
        },
        timeout=60,
    )
    if resp.status_code != 200:
        raise RuntimeError(
            f"Aspire auth failed: HTTP {resp.status_code}, body: {resp.text[:500]}"
        )
    body = resp.json()
    token = body.get("Token")
    if not token:
        raise RuntimeError(f"Aspire auth OK but no token field. Keys: {list(body.keys())}")
    return token


def api_get(configuration, api_state, path, params=None):
    """GET with token refresh on 401 and backoff on 429 / 5xx."""
    url = configuration["base_url"] + path
    for attempt in range(MAX_RETRIES):
        resp = requests.get(
            url,
            headers={"Authorization": f"Bearer {api_state['token']}"},
            params=params,
            timeout=120,
        )
        if resp.status_code == 401:
            api_state["token"] = get_token(configuration)
            continue
        if resp.status_code == 429 or resp.status_code >= 500:
            time.sleep(min(60, 5 * (attempt + 1)))
            continue
        if resp.status_code != 200:
            raise RuntimeError(f"{path} HTTP {resp.status_code}: {resp.text[:300]}")
        return resp.json()
    raise RuntimeError(f"{path}: failed after {MAX_RETRIES} attempts")


def extract_records(body):
    if isinstance(body, dict):
        return body.get("value", [])
    return body or []


def schema(configuration):
    return [
        {"table": table, "primary_key": spec["primary_key"]}
        for table, spec in TABLES.items()
    ]


def fetch_table(configuration, api_state, table, spec, out):
    """Runs in a worker thread: pushes records and a done/error marker onto the queue."""
    try:
        skip = 0
        rows = 0
        while True:
            params = {"$top": PAGE_SIZE, "$skip": skip} if spec["paged"] else None
            records = extract_records(api_get(configuration, api_state, spec["path"], params))
            for record in records:
                out.put(("rec", table, record))
            rows += len(records)
            if not spec["paged"] or len(records) < PAGE_SIZE:
                break
            skip += PAGE_SIZE
        out.put(("done", table, rows))
    except Exception as exc:
        # Some endpoints need extra filters (e.g. InvoiceArchives needs an InvoiceDate range).
        # Skip those tables instead of failing the whole sync.
        if "HTTP 400" in str(exc):
            print(f"SKIPPED {table}: {exc}", flush=True)
            out.put(("done", table, 0))
        else:
            out.put(("err", table, exc))


def update(configuration, state):
    state = state or {}
    done = set(state.get("done", []))
    api_state = {"token": get_token(configuration)}
    todo = [(t, s) for t, s in TABLES.items() if t not in done]

    out = queue.Queue()
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        for table, spec in todo:
            pool.submit(fetch_table, configuration, api_state, table, spec, out)

        remaining = len(todo)
        while remaining:
            kind, table, payload = out.get()
            if kind == "rec":
                yield op.upsert(table=table, data=payload)
            elif kind == "done":
                print(f"{table}: {payload} rows", flush=True)
                done.add(table)
                remaining -= 1
                # Per-table checkpoint, so a failure does not restart the whole sync.
                yield op.checkpoint(state={"done": sorted(done)})
            else:
                raise payload

    # Full run finished: clear state so the next scheduled sync starts fresh.
    yield op.checkpoint(state={})


connector = Connector(update=update, schema=schema)

if __name__ == "__main__":
    connector.debug()
