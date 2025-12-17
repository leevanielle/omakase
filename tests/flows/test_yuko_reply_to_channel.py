"""
Test file for yuko_reply_to_channel.py
"""

import pytest
from unittest.mock import Mock, patch
from flows.yuko_reply_to_channel import yuko_reply_to_channel


@pytest.fixture
def mock_message():
    """Mock message data"""
    return {
        "_id": "msg123",
        "rawText": "Hello Yuko, how are you today?",
        "tags": ["tag456"]
    }


@pytest.fixture
def mock_user():
    """Mock user data"""
    return {
        "_id": "user789",
        "profile": {
            "firstName": "John",
            "lastName": "Doe"
        }
    }


@pytest.fixture
def mock_yuko_response():
    """Mock Yuko API response"""
    return {
        "rawText": "@John Doe, I'm doing great! How can I help you today?",
        "text": "<span data-id=\"user789\" data-firstname=\"John\" data-lastname=\"Doe\" class=\"mention-item\" data-type=\"mention\" data-label=\"John Doe\">John Doe</span>, I'm doing great! How can I help you today?"
    }


class TestYukoReplyToChannel:
    """Test class for yuko_reply_to_channel flow"""

    @patch('flows.yuko_reply_to_channel.Yuko')
    @patch('flows.yuko_reply_to_channel.send_message')
    @patch('flows.yuko_reply_to_channel.get_omakase_env')
    def test_flow_basic_functionality(self, mock_get_env, mock_send_message, mock_yuko_class, mock_message, mock_user, mock_yuko_response):
        """Test basic flow functionality"""
        # Setup mocks
        mock_get_env.return_value = 'test_user_id'
        
        mock_yuko_instance = Mock()
        mock_yuko_class.return_value = mock_yuko_instance
        mock_yuko_instance.ask.submit.return_value.result.return_value = mock_yuko_response
        mock_send_message.submit.return_value.result.return_value = None

        # Run flow
        yuko_reply_to_channel(mock_message, mock_user)

        # Verify Yuko was called correctly
        mock_yuko_instance.ask.submit.assert_called_once()
        call_args = mock_yuko_instance.ask.submit.call_args
        assert call_args[1]['query'] == "Hello Yuko, how are you today?"
        assert "John Doe" in call_args[1]['system']
        assert call_args[1]['json_mode'] is True

        # Verify send_message was called
        mock_send_message.submit.assert_called_once()

    @patch('flows.yuko_reply_to_channel.Yuko')
    @patch('flows.yuko_reply_to_channel.send_message')
    @patch('flows.yuko_reply_to_channel.get_omakase_env')
    def test_flow_with_custom_app(self, mock_get_env, mock_send_message, mock_yuko_class, mock_message, mock_user, mock_yuko_response):
        """Test flow with custom app parameter"""
        # Setup mocks
        mock_get_env.return_value = 'test_user_id'
        
        mock_yuko_instance = Mock()
        mock_yuko_class.return_value = mock_yuko_instance
        mock_yuko_instance.ask.submit.return_value.result.return_value = mock_yuko_response
        mock_send_message.submit.return_value.result.return_value = None

        # Test with custom app
        custom_app = "custom_app"
        yuko_reply_to_channel(mock_message, mock_user, app=custom_app)

        # Verify send_message was called with custom app
        call_args = mock_send_message.submit.call_args
        assert call_args[1]['app'] == custom_app
