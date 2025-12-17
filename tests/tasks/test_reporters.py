import pytest
from unittest.mock import patch, MagicMock
from tasks.reporters import get_reporting_emails, get_reporting_user_ids, get_tt_reporting_emails


class TestGetReportingEmails:
    def test_returns_emails_from_env_var(self):
        with patch('tasks.reporters.get_omakase_env') as mock_env:
            mock_env.side_effect = lambda key, default='': {
                'CURRENT_ENV': 'alpha',
                'REPORTING_EMAILS': 'admin@example.com,team@example.com'
            }.get(key, default)

            result = get_reporting_emails.fn()

            assert result == ["admin@example.com", "team@example.com"]

    def test_returns_empty_list_when_no_env_var(self):
        with patch('tasks.reporters.get_omakase_env') as mock_env:
            mock_env.side_effect = lambda key, default='': {
                'CURRENT_ENV': 'alpha',
                'REPORTING_EMAILS': ''
            }.get(key, default)

            result = get_reporting_emails.fn()

            assert result == []


class TestGetReportingUserIds:
    def test_returns_ids_from_env_var_in_alpha(self):
        with patch('tasks.reporters.get_omakase_env') as mock_env:
            mock_env.side_effect = lambda key, default='': {
                'CURRENT_ENV': 'alpha',
                'REPORTING_USER_IDS': 'user-123,user-456'
            }.get(key, default)

            result = get_reporting_user_ids.fn()

            assert result == ["user-123", "user-456"]

    def test_returns_all_staff_ids_for_prod(self):
        with patch('tasks.reporters.get_omakase_env') as mock_env:
            mock_env.return_value = 'prod'

            mock_collection = MagicMock()
            mock_collection.find.return_value = [
                {"userId": "user1"},
                {"userId": "user2"},
                {"userId": "user3"}
            ]

            with patch('tasks.reporters.MongoDBClientManager') as mock_mongo:
                mock_mongo.return_value.__enter__.return_value = {
                    "v1": {"roles": mock_collection}
                }

                result = get_reporting_user_ids.fn()

                assert result == ["user1", "user2", "user3"]
                mock_collection.find.assert_called_once_with(
                    {"isStaff": True},
                    {"userId": 1}
                )


class TestGetTTReportingEmails:
    def test_success_returns_success_emails(self):
        with patch('tasks.reporters.get_omakase_env') as mock_env:
            mock_env.side_effect = lambda key, default='': {
                'CURRENT_ENV': 'prod',
                'TT_SUCCESS_EMAILS': 'billing@example.com,finance@example.com'
            }.get(key, default)

            result = get_tt_reporting_emails.fn(success=True)

            assert result == ["billing@example.com", "finance@example.com"]

    def test_error_returns_error_emails(self):
        with patch('tasks.reporters.get_omakase_env') as mock_env:
            mock_env.side_effect = lambda key, default='': {
                'CURRENT_ENV': 'prod',
                'TT_ERROR_EMAILS': 'dev@example.com,ops@example.com'
            }.get(key, default)

            result = get_tt_reporting_emails.fn(success=False)

            assert result == ["dev@example.com", "ops@example.com"]

    def test_returns_empty_when_no_env_var(self):
        with patch('tasks.reporters.get_omakase_env') as mock_env:
            mock_env.side_effect = lambda key, default='': {
                'CURRENT_ENV': 'alpha',
                'TT_SUCCESS_EMAILS': ''
            }.get(key, default)

            result = get_tt_reporting_emails.fn(success=True)

            assert result == []
