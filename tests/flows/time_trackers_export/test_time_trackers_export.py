import os
import sys
from datetime import datetime, timedelta
from unittest.mock import Mock, patch, MagicMock, mock_open
import pytest

# Mock the environment before importing
with patch.dict(os.environ, {
    'CURRENT_ENV': 'test',
    'DB_URL': 'mongodb://test:test@localhost:27017/test',
    'OMAKASE_ENV': 'test'
}):
    with patch('tasks.manage_envs.get_omakase_env') as mock_get_env:
        mock_get_env.return_value = 'test'
        
        # Import the flow and functions we're testing
        from flows.time_trackers_export import (
            time_trackers_export,
            get_time_tracker_data,
            generate_csv_content,
            get_time_tracker_report_pipeline
        )
        from tasks.utils import get_full_name


@pytest.fixture
def mock_auth_user():
    """Mock auth user for testing."""
    return {
        "_id": "test-user-id",
        "profile": {
            "firstName": "Test",
            "lastName": "User"
        },
        "emails": [{"address": "test@example.com"}]
    }


@pytest.fixture
def sample_time_tracker_data():
    """Sample time tracker data."""
    return [
        {
            "member": {
                "profile": {
                    "firstName": "John",
                    "lastName": "Doe"
                }
            },
            "project": {"title": "Website Redesign"},
            "task": {"title": "Homepage Design"},
            "messages": {
                "data": [{"rawText": "Working on mockups", "text": "Working on mockups"}]
            },
            "timeTracker": {
                "createdAt": datetime(2025, 1, 15, 10, 30),
                "accumulative": "03:30:00",
                "notes": "Working on mockups",
                "times": [
                    {"start": "2025-01-15T10:00:00Z", "stop": "2025-01-15T13:30:00Z"}
                ]
            }
        },
        {
            "member": {
                "profile": {
                    "firstName": "Jane",
                    "lastName": "Smith"
                }
            },
            "project": {"title": "Mobile App"},
            "task": {"title": "Code Review"},
            "messages": {"data": []},
            "timeTracker": {
                "createdAt": datetime(2025, 1, 16, 14, 0),
                "accumulative": "02:00:00",
                "times": [
                    {"start": "2025-01-16T14:00:00Z", "stop": "2025-01-16T16:00:00Z"}
                ]
            }
        }
    ]


class TestGetFullName:
    """Test the get_full_name helper function."""
    
    def test_get_full_name_both_names(self):
        """Test with both first and last name."""
        profile = {"firstName": "John", "lastName": "Doe"}
        result = get_full_name(profile)
        assert result == "John Doe"
    
    def test_get_full_name_first_only(self):
        """Test with only first name."""
        profile = {"firstName": "John"}
        result = get_full_name(profile)
        assert result == "John"
    
    def test_get_full_name_last_only(self):
        """Test with only last name."""
        profile = {"lastName": "Doe"}
        result = get_full_name(profile)
        assert result == "Doe"
    
    def test_get_full_name_empty_profile(self):
        """Test with empty profile."""
        profile = {}
        result = get_full_name(profile)
        assert result is None
    
    def test_get_full_name_none_values(self):
        """Test with None values."""
        profile = {"firstName": None, "lastName": None}
        result = get_full_name(profile)
        assert result is None


class TestGetTimeTrackerReportPipeline:
    """Test the MongoDB aggregation pipeline generator."""
    
    def test_pipeline_with_convert(self):
        """Test pipeline generation with date conversion."""
        selector = {"orgId": "test-org"}
        pipeline = get_time_tracker_report_pipeline(
            selector=selector,
            order_by=-1,
            sort_by="createdAt",
            page_size=0,
            fetch_limit=100,
            use_convert=True
        )
        
        expected_stages = [
            {"$addFields": {"createdAt": {"$convert": {"input": "$createdAt", "to": "date"}}}},
            {"$match": {"orgId": "test-org"}},
            {"$sort": {"createdAt": -1}},
            {"$skip": 0},
            {"$limit": 100}
        ]
        
        assert pipeline == expected_stages
    
    def test_pipeline_without_convert(self):
        """Test pipeline generation without date conversion."""
        selector = {"orgId": "test-org", "project._id": "project-123"}
        pipeline = get_time_tracker_report_pipeline(
            selector=selector,
            order_by=1,
            sort_by="title",
            page_size=50,
            fetch_limit=200,
            use_convert=False
        )
        
        expected_stages = [
            {"$match": {"orgId": "test-org", "project._id": "project-123"}},
            {"$sort": {"title": 1}},
            {"$skip": 50},
            {"$limit": 200}
        ]
        
        assert pipeline == expected_stages


class TestGetTimeTrackerData:
    """Test the get_time_tracker_data task."""
    
    @patch('flows.time_trackers_export.MongoDBClientManager')
    @patch('flows.time_trackers_export.get_time_total_delta')
    def test_get_time_tracker_data_success(self, mock_time_delta, mock_mongo):
        """Test successful data retrieval."""
        # Mock MongoDB response
        mock_client = MagicMock()
        mock_mongo.return_value.__enter__.return_value = mock_client
        
        mock_collection = Mock()
        mock_collection.aggregate.return_value = [
            {
                "_id": "tracker-1",
                "orgId": "org-123",
                "createdAt": datetime(2025, 1, 15, 10, 30),
                "member": {"profile": {"firstName": "John", "lastName": "Doe"}},
                "project": {"title": "Test Project"},
                "task": {"title": "Test Task"},
                "messages": {"data": [{"text": "Test message"}]},
                "timeTracker": {
                    "times": [{"start": "2025-01-15T10:00:00Z", "stop": "2025-01-15T13:30:00Z"}]
                }
            }
        ]
        mock_client.__getitem__.return_value.__getitem__.return_value = mock_collection
        
        # Mock time calculation
        mock_time_delta.return_value = 12600  # 3.5 hours in seconds
        
        result = get_time_tracker_data(
            org_id="org-123",
            project_ids=["project-456"],
            start_date=datetime(2025, 1, 1),
            end_date=datetime(2025, 1, 31)
        )
        
        assert len(result["data"]) == 1
        assert result["data"][0]["member"]["profile"]["firstName"] == "John"
        assert result["data"][0]["timeTracker"]["accumulative"] == "3:30:00"
        
        # Verify the selector was built correctly
        call_args = mock_collection.aggregate.call_args[0][0]
        match_stage = next(stage for stage in call_args if "$match" in stage)
        expected_selector = {
            "orgId": "org-123",
            "project._id": {"$in": ["project-456"]},
            "createdAt": {"$gte": datetime(2025, 1, 1), "$lte": datetime(2025, 1, 31)}
        }
        assert match_stage["$match"] == expected_selector
    
    @patch('flows.time_trackers_export.MongoDBClientManager')
    def test_get_time_tracker_data_empty_result(self, mock_mongo):
        """Test handling of empty results."""
        mock_client = MagicMock()
        mock_mongo.return_value.__enter__.return_value = mock_client
        
        mock_collection = Mock()
        mock_collection.aggregate.return_value = []
        mock_client.__getitem__.return_value.__getitem__.return_value = mock_collection
        
        result = get_time_tracker_data(org_id="org-123")
        
        assert result["data"] == []
    
    @patch('flows.time_trackers_export.MongoDBClientManager')
    def test_get_time_tracker_data_malformed_record(self, mock_mongo):
        """Test handling of malformed records."""
        mock_client = MagicMock()
        mock_mongo.return_value.__enter__.return_value = mock_client
        
        mock_collection = Mock()
        mock_collection.aggregate.return_value = [
            {"_id": "tracker-1"},  # Missing required fields
            {
                "_id": "tracker-2",
                "createdAt": datetime(2025, 1, 15),
                "member": {"profile": {"firstName": "John"}},
                "timeTracker": {"times": []}
            }
        ]
        mock_client.__getitem__.return_value.__getitem__.return_value = mock_collection
        
        result = get_time_tracker_data(org_id="org-123")
        
        # Should only process the valid record
        print(result)
        assert len(result["data"]) == 1
        assert result["data"][0]["member"]["profile"]["firstName"] == "John"


class TestGenerateCsvContent:
    """Test the generate_csv_content task."""
    
    @patch('flows.time_trackers_export.get_time_total_delta')
    def test_generate_csv_content_success(self, mock_time_delta, sample_time_tracker_data):
        """Test successful CSV generation."""
        # Mock time calculation
        mock_time_delta.side_effect = [12600, 7200]  # 3.5 and 2 hours
        
        result = generate_csv_content(time_tracker_data=sample_time_tracker_data, client_name="Test")
        
        lines = result.split('\n')
        assert lines[0] == "Name,Client,Project,Task,Notes,Date,Worked Time,Time"
        assert len(lines) == 3  # Header + 2 data rows
        
        # Check first data row
        row1_fields = lines[1].split(',')
        assert row1_fields[0] == "John Doe"
        assert row1_fields[1] == "Test"
        assert row1_fields[2] == "Website Redesign"
        assert row1_fields[3] == "Homepage Design"
        assert row1_fields[4] == "Working on mockups"
        assert row1_fields[7] == "3.5"
    
    def test_generate_csv_content_empty_data(self):
        """Test CSV generation with empty data."""
        result = generate_csv_content(time_tracker_data=[], client_name="Test")
        
        lines = result.split('\n')
        assert len(lines) == 1
        assert lines[0] == "Name,Client,Project,Task,Notes,Date,Worked Time,Time"
    
    @patch('flows.time_trackers_export.get_time_total_delta')
    def test_generate_csv_content_with_special_characters(self, mock_time_delta):
        """Test CSV generation with special characters that need escaping."""
        mock_time_delta.return_value = 3600
        
        data = [{
            "member": {"profile": {"firstName": "John", "lastName": "Doe"}},
            "project": {"title": "Project, with comma"},
            "task": {"title": 'Task "with quotes"'},
            "messages": {"data": [{"text": "Notes\nwith newline"}]},
            "timeTracker": {
                "createdAt": datetime(2025, 1, 15, 10, 30),
                "accumulative": "01:00:00",
                "notes": "Notes\nwith newline",
                "times": [{"start": "2025-01-15T10:00:00Z", "stop": "2025-01-15T11:00:00Z"}]
            }
        }]
        
        result = generate_csv_content(time_tracker_data=data, client_name="Test")
        
        # Check that special characters are properly escaped in the raw CSV content
        assert '"Project, with comma"' in result
        assert '"Task ""with quotes"""' in result
        assert '"Notes\nwith newline"' in result  # Check for the literal \n in the CSV
    
    @patch('flows.time_trackers_export.get_time_total_delta')
    def test_generate_csv_content_missing_fields(self, mock_time_delta):
        """Test CSV generation with missing fields."""
        mock_time_delta.return_value = 1800
        
        data = [{
            "member": {},  # Missing profile
            "project": None,  # Missing project
            "task": {},  # Missing task title
            "messages": {"data": []},  # No messages
            "timeTracker": {
                "createdAt": datetime(2025, 1, 15, 10, 30),
                "accumulative": "00:30:00",
                "times": [{"start": "2025-01-15T10:00:00Z", "stop": "2025-01-15T10:30:00Z"}]
            }
        }]
        
        result = generate_csv_content(time_tracker_data=data, client_name="Test")
        lines = result.split('\n')
        
        # Should handle missing fields gracefully with empty strings
        row_fields = lines[1].split(',')
        assert row_fields[0] == ""  # Empty name
        assert row_fields[1] == "Test"
        assert row_fields[2] == ""  # Empty project
        assert row_fields[3] == ""  # Empty task
        assert row_fields[4] == ""  # Empty notes
        assert row_fields[7] == "0.5"  # Hours should still be calculated


class TestTimeTrackerExportFlow:
    """Test the main time_trackers_export flow."""
    
    @patch('flows.time_trackers_export.upload_file_to_cloudinary')
    @patch('flows.time_trackers_export.save_stub')
    @patch('flows.time_trackers_export.send_emails')
    @patch('flows.time_trackers_export.generate_csv_content')
    @patch('flows.time_trackers_export.get_time_tracker_data')
    @patch('builtins.open', new_callable=mock_open, read_data="Success email template: {org_name} - {record_count} records exported on {timestamp}")
    def test_flow_success(self, mock_file, mock_get_data, mock_generate_csv, mock_send_email, 
                         mock_save_stub, mock_upload, sample_time_tracker_data, mock_auth_user):
        """Test successful flow execution."""
        # Mock task submissions and results
        mock_get_data_future = Mock()
        mock_get_data_future.result.return_value = {
            "data": sample_time_tracker_data,
            "project_names": ["Website Redesign", "Mobile App"]
        }
        mock_get_data.submit.return_value = mock_get_data_future
        
        mock_csv_future = Mock()
        mock_csv_future.result.return_value = "Name,Client,Project,Task\nJohn Doe,Project1,Task1"
        mock_generate_csv.submit.return_value = mock_csv_future
        
        mock_email_future = Mock()
        mock_email_future.result.return_value = None
        mock_send_email.submit.return_value = mock_email_future
        
        mock_stub_future = Mock()
        mock_stub_future.result.return_value = None
        mock_save_stub.submit.return_value = mock_stub_future
        
        # Mock file upload
        mock_upload.return_value = {"secure_url": "https://test.com/log.txt"}
        
        with patch('flows.time_trackers_export.flow_run') as mock_flow_run, \
             patch('flows.time_trackers_export.MongoDBClientManager') as mock_mongo:
            mock_flow_run.get_flow_run_ui_url.return_value = "https://prefect.com/run/123"
            
            # Mock org lookup
            mock_client = MagicMock()
            mock_mongo.return_value.__enter__.return_value = mock_client
            mock_orgs = Mock()
            mock_orgs.find_one.return_value = {"name": "Test Organization"}
            mock_client.__getitem__.return_value.__getitem__.return_value = mock_orgs
            
            result = time_trackers_export(
                org_id="org-123",
                project_ids=["project-456"],
                start_date=datetime(2025, 1, 1),
                end_date=datetime(2025, 1, 31),
                auth_user=mock_auth_user
            )
        
        assert result["status"] == "success"
        assert result["total_records"] == 2
        assert "Successfully exported 2 time tracker records" in result["message"]
        
        # Verify tasks were called
        mock_get_data.submit.assert_called_once()
        mock_generate_csv.submit.assert_called_once()
        mock_send_email.submit.assert_called_once()
        mock_save_stub.submit.assert_called_once()
        
        # Verify email was sent with correct parameters
        email_call = mock_send_email.submit.call_args[1]
        assert "test@example.com" in email_call["recipients"]
        assert "[test] - Time Tracker Report for Test Organization (2 records)" in email_call["subject"]
        assert email_call["filename"] == "Time-Tracker-Report.csv"
        assert email_call["content_type"] == "text/csv"
    
    @patch('flows.time_trackers_export.get_time_tracker_data')
    def test_flow_no_data(self, mock_get_data, mock_auth_user):
        """Test flow execution when no data is found."""
        mock_get_data_future = Mock()
        mock_get_data_future.result.return_value = {"data": [], "project_names": []}
        mock_get_data.submit.return_value = mock_get_data_future
        
        with patch('flows.time_trackers_export.MongoDBClientManager') as mock_mongo:
            # Mock org lookup
            mock_client = MagicMock()
            mock_mongo.return_value.__enter__.return_value = mock_client
            mock_orgs = Mock()
            mock_orgs.find_one.return_value = {"name": "Test Organization"}
            mock_client.__getitem__.return_value.__getitem__.return_value = mock_orgs
            
            result = time_trackers_export(
                org_id="org-123",
                auth_user=mock_auth_user
            )
        
        assert result["status"] == "success"
        assert result["total_records"] == 0
        assert result["message"] == "No data found for the specified criteria"
    
    
    @patch('flows.time_trackers_export.get_time_tracker_data')
    def test_flow_default_project_name(self, mock_get_data, mock_auth_user):
        """Test flow with default project name when not provided."""
        mock_get_data_future = Mock()
        mock_get_data_future.result.return_value = {"data": [], "project_names": []}
        mock_get_data.submit.return_value = mock_get_data_future
        
        with patch('flows.time_trackers_export.MongoDBClientManager') as mock_mongo:
            # Mock org lookup
            mock_client = MagicMock()
            mock_mongo.return_value.__enter__.return_value = mock_client
            mock_orgs = Mock()
            mock_orgs.find_one.return_value = {"name": "Test Organization"}
            mock_client.__getitem__.return_value.__getitem__.return_value = mock_orgs
            
            result = time_trackers_export(
                org_id="org-123",
                auth_user=mock_auth_user
            )
        
        # Should use default project name "All Projects"
        assert result["status"] == "success"
    
    @patch('flows.time_trackers_export.upload_file_to_cloudinary')
    @patch('flows.time_trackers_export.save_stub')
    @patch('flows.time_trackers_export.send_emails')
    @patch('flows.time_trackers_export.generate_csv_content')
    @patch('flows.time_trackers_export.get_time_tracker_data')
    @patch('builtins.open', new_callable=mock_open, read_data="Success template")
    def test_flow_with_date_range(self, mock_file, mock_get_data, mock_generate_csv, 
                                 mock_send_email, mock_save_stub, mock_upload, 
                                 sample_time_tracker_data, mock_auth_user):
        """Test flow execution with specific date range."""
        mock_get_data_future = Mock()
        mock_get_data_future.result.return_value = {"data": sample_time_tracker_data, "project_names": ["Test Project", "Mobile App"]}
        mock_get_data.submit.return_value = mock_get_data_future
        
        mock_csv_future = Mock()
        mock_csv_future.result.return_value = "csv content"
        mock_generate_csv.submit.return_value = mock_csv_future
        
        mock_email_future = Mock()
        mock_email_future.result.return_value = None
        mock_send_email.submit.return_value = mock_email_future
        
        mock_stub_future = Mock()
        mock_stub_future.result.return_value = None
        mock_save_stub.submit.return_value = mock_stub_future
        
        mock_upload.return_value = {"secure_url": "https://test.com/log.txt"}
        
        start_date = datetime(2025, 1, 1)
        end_date = datetime(2025, 1, 31)
        
        with patch('flows.time_trackers_export.flow_run') as mock_flow_run, \
             patch('flows.time_trackers_export.MongoDBClientManager') as mock_mongo:
            mock_flow_run.get_flow_run_ui_url.return_value = "https://prefect.com/run/123"
            
            # Mock org lookup
            mock_client = MagicMock()
            mock_mongo.return_value.__enter__.return_value = mock_client
            mock_orgs = Mock()
            mock_orgs.find_one.return_value = {"name": "Test Organization"}
            mock_client.__getitem__.return_value.__getitem__.return_value = mock_orgs
            
            result = time_trackers_export(
                org_id="org-123",
                start_date=start_date,
                end_date=end_date,
                auth_user=mock_auth_user
            )
        
        # Verify get_time_tracker_data was called with date range
        call_args = mock_get_data.submit.call_args[1]
        assert call_args["start_date"] == start_date
        assert call_args["end_date"] == end_date
        
        assert result["status"] == "success"


if __name__ == "__main__":
    pytest.main([__file__, "-v"])