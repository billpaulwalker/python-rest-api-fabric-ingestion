

"""Unit tests for GitHub API connectivity, retries, and pagination."""

import json

from unittest.mock import patch

import pytest
import requests

from api_ingestion.client import GitHubAPIClient


# ---------------------------------------------------------
# Shared test utilities
# ---------------------------------------------------------

def make_response(status, data=None, headers=None):
    """Create a mocked HTTP response."""

    response = requests.Response()
    response.status_code = status
    response._content = json.dumps(
        data if data is not None else {}
    ).encode("utf-8")

    response.headers.update(headers or {})
    response.url = "https://api.github.com/test"

    return response


@pytest.fixture
def client():
    """Create a test client without real credentials."""

    api = GitHubAPIClient(
        base_url="https://api.github.com",
        token="fake-token",
        max_attempts=3,
        initial_backoff=0,
        max_rate_limit_wait=120,
    )

    yield api
    api.close()


# ---------------------------------------------------------
# 1. Successful authentication / HTTP response
# ---------------------------------------------------------

def test_successful_request(client):
    response = make_response(
        200,
        {"login": "tester"},
    )

    with patch.object(
        client.session,
        "get",
        return_value=response,
    ):
        user = client.verify_authentication()

    assert user["login"] == "tester"
    assert client.request_count == 1
    assert client.retry_count == 0


# ---------------------------------------------------------
# 2. HTTP 401 - Do not retry authentication failures
# ---------------------------------------------------------

def test_unauthorized_does_not_retry(client):
    response = make_response(
        401,
        {"message": "Bad credentials"},
    )

    with patch.object(
        client.session,
        "get",
        return_value=response,
    ) as mock_get:

        with pytest.raises(requests.HTTPError):
            client.verify_authentication()

    assert mock_get.call_count == 1
    assert client.retry_count == 0


# ---------------------------------------------------------
# 3. HTTP 503 - Retry and recover
# ---------------------------------------------------------

@patch("api_ingestion.client.time.sleep")
def test_server_error_then_success(mock_sleep, client):
    responses = [
        make_response(503),
        make_response(200, {"login": "tester"}),
    ]

    with patch.object(
        client.session,
        "get",
        side_effect=responses,
    ):
        result = client.verify_authentication()

    assert result["login"] == "tester"
    assert client.request_count == 2
    assert client.retry_count == 1
    mock_sleep.assert_called_once()


# ---------------------------------------------------------
# 4. HTTP 429 - Respect Retry-After
# ---------------------------------------------------------

@patch("api_ingestion.client.time.sleep")
def test_rate_limit_retry_after(mock_sleep, client):
    responses = [
        make_response(
            429,
            headers={"Retry-After": "2"},
        ),
        make_response(200, {"login": "tester"}),
    ]

    with patch.object(
        client.session,
        "get",
        side_effect=responses,
    ):
        client.verify_authentication()

    assert client.retry_count == 1
    mock_sleep.assert_called_once_with(2.0)


# ---------------------------------------------------------
# 5. HTTP 429 - Reject excessive wait times
# ---------------------------------------------------------

def test_rate_limit_wait_too_long(client):
    response = make_response(
        429,
        headers={"Retry-After": "600"},
    )

    with patch.object(
        client.session,
        "get",
        return_value=response,
    ):

        with pytest.raises(
            RuntimeError,
            match="maximum",
        ):
            client.verify_authentication()

    assert client.retry_count == 0


# ---------------------------------------------------------
# 6. Timeout - Retry and recover
# ---------------------------------------------------------

@patch("api_ingestion.client.time.sleep")
def test_timeout_then_success(mock_sleep, client):
    responses = [
        requests.Timeout("Simulated timeout"),
        make_response(200, {"login": "tester"}),
    ]

    with patch.object(
        client.session,
        "get",
        side_effect=responses,
    ):
        result = client.verify_authentication()

    assert result["login"] == "tester"
    assert client.request_count == 2
    assert client.retry_count == 1
    mock_sleep.assert_called_once()


# ---------------------------------------------------------
# 7. Pagination - Standard GitHub repository URL
# ---------------------------------------------------------

def test_pagination_follows_link_header(client):
    next_url = (
        "https://api.github.com/repos/"
        "microsoft/vscode/issues?page=2"
    )

    first = make_response(
        200,
        [{"id": 1}],
        headers={
            "Link": f'<{next_url}>; rel="next"'
        },
    )

    second = make_response(
        200,
        [{"id": 2}],
    )

    with patch.object(
        client.session,
        "get",
        side_effect=[first, second],
    ) as mock_get:

        pages = list(
            client.get_issues(
                owner="microsoft",
                repository="vscode",
            )
        )

    assert len(pages) == 2
    assert mock_get.call_count == 2

    assert pages[0][0]["id"] == 1
    assert pages[1][0]["id"] == 2


# ---------------------------------------------------------
# 8. Pagination - Maximum page limit
# ---------------------------------------------------------

def test_pagination_limit_fails(client):
    next_url = (
        "https://api.github.com/repos/"
        "microsoft/vscode/issues?page=2"
    )

    first = make_response(
        200,
        [{"id": 1}],
        headers={
            "Link": f'<{next_url}>; rel="next"'
        },
    )

    with patch.object(
        client.session,
        "get",
        return_value=first,
    ):

        with pytest.raises(
            RuntimeError,
            match="max_pages",
        ):
            list(
                client.get_issues(
                    owner="microsoft",
                    repository="vscode",
                    max_pages=1,
                )
            )


# ---------------------------------------------------------
# 9. Pagination - Numeric GitHub repository ID
# ---------------------------------------------------------

def test_pagination_with_numeric_repository_id(client):
    """Accept GitHub's numeric repository pagination URLs."""

    next_url = (
        "https://api.github.com/repositories/"
        "41881900/issues?per_page=100&page=2"
    )

    first = make_response(
        200,
        [{"id": 1}],
        headers={
            "Link": f'<{next_url}>; rel="next"'
        },
    )

    second = make_response(
        200,
        [{"id": 2}],
    )

    with patch.object(
        client.session,
        "get",
        side_effect=[first, second],
    ) as mock_get:

        pages = list(
            client.get_issues(
                owner="microsoft",
                repository="vscode",
            )
        )

    assert len(pages) == 2
    assert mock_get.call_count == 2

    assert pages[0][0]["id"] == 1
    assert pages[1][0]["id"] == 2


# ---------------------------------------------------------
# Page order while issues change during a run
# ---------------------------------------------------------

class PositionalIssueServer:
    """Fake GitHub issues endpoint that pages by position.

    Like GitHub, each page is cut from the list as it is when that
    page is requested, so an update between two requests shifts the
    records that have not been read yet. ``update_after_page`` changes
    one issue's ``updated_at`` after that page has been served.
    """

    BASE = "https://api.github.com/repos/microsoft/vscode/issues"

    def __init__(self, issues, per_page, update_after_page, force_direction=None):
        self.issues = {issue["id"]: dict(issue) for issue in issues}
        self.per_page = per_page
        self.update_after_page = update_after_page
        self.force_direction = force_direction
        self.requested_directions = []

    def get(self, url, params=None, **kwargs):
        if params is not None:
            direction = params["direction"]
            page = 1
        else:
            query = dict(
                part.split("=") for part in url.split("?", 1)[1].split("&")
            )
            direction = query["direction"]
            page = int(query["page"])

        self.requested_directions.append(direction)
        direction = self.force_direction or direction

        ordered = sorted(
            self.issues.values(),
            key=lambda issue: (issue["updated_at"], issue["id"]),
            reverse=direction == "desc",
        )
        start = (page - 1) * self.per_page
        records = [dict(issue) for issue in ordered[start:start + self.per_page]]

        headers = {}
        if start + self.per_page < len(ordered):
            next_url = (
                f"{self.BASE}?direction={direction}&per_page="
                f"{self.per_page}&page={page + 1}"
            )
            headers["Link"] = f'<{next_url}>; rel="next"'

        id_to_update, new_time = self.update_after_page[1]
        if page == self.update_after_page[0]:
            self.issues[id_to_update]["updated_at"] = new_time

        return make_response(200, records, headers=headers)


RUN_STARTED = "2026-01-01T12:00:00Z"

# Six issues updated before the run; issue 1 is updated again during it.
SHIFTING_ISSUES = [
    {"id": n, "updated_at": f"2026-01-01T10:0{n}:00Z"} for n in range(1, 7)
]
MID_RUN_UPDATE = (1, "2026-01-01T12:30:00Z")


def fetched_before_run(client, server):
    with patch.object(client.session, "get", side_effect=server.get):
        pages = list(client.get_issues(owner="microsoft", repository="vscode"))

    return [
        record["id"]
        for page in pages
        for record in page
        if record["updated_at"] <= RUN_STARTED
    ]


def test_oldest_first_paging_skips_a_shifted_issue(client):
    """Why the client must not page oldest first.

    Issue 1 is read on page 1 and then updated, so it moves to the end.
    The unread issues shift up one place and issue 3 is never served.
    Its updated_at is below the new watermark, so the overlap cannot
    recover it either.
    """

    server = PositionalIssueServer(
        SHIFTING_ISSUES,
        per_page=2,
        update_after_page=(1, MID_RUN_UPDATE),
        force_direction="asc",
    )

    fetched = fetched_before_run(client, server)

    assert 3 not in fetched
    assert set(fetched) == {1, 2, 4, 5, 6}


def test_client_pages_newest_first_and_misses_nothing(client):
    """Newest first: the same update shifts unread pages down instead.

    Issue 1 has not been read yet when it is updated. It moves to the
    front, so the unread issues shift down one place: issue 5 is served
    twice and none is skipped. Issue 1's new version is after the run
    started and belongs to the next run.
    """

    server = PositionalIssueServer(
        SHIFTING_ISSUES,
        per_page=2,
        update_after_page=(1, MID_RUN_UPDATE),
    )

    fetched = fetched_before_run(client, server)

    assert set(server.requested_directions) == {"desc"}
    assert set(fetched) == {2, 3, 4, 5, 6}
    assert fetched.count(5) == 2
