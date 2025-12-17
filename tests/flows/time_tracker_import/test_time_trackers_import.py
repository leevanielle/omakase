import io
import json
import os
import sys
import uuid
from datetime import datetime
from unittest.mock import Mock, patch, MagicMock, ANY
import pandas as pd
import pytest

# Add parent directory to path to allow imports
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))))

# Mock the environment and Prefect before importing
with patch.dict(os.environ, {
    'CURRENT_ENV': 'test',
    'DB_URL': 'mongodb://test:test@localhost:27017/test',
    'REDIS_URL': 'redis://localhost:6379',
    'OMAKASE_ENV': 'test'
}):
    with patch('tasks.manage_envs.Variable') as mock_variable:
        mock_variable.get.return_value = {'CURRENT_ENV': 'test'}
        with patch('tasks.mongodb_client.get_omakase_env') as mock_get_env:
            mock_get_env.return_value = 'mongodb://test:test@localhost:27017/test'
            
            # Import the flow and tasks we're testing
            from flows.time_trackers_import import (
                time_trackers_import,
                initialize_csv_processor,
                validate_and_correct_csv,
                insert_metadata_task,
                process_single_row,
                get_or_create_task,
                create_new_task,
                create_task_description_message,
                create_tasks_in_bulk,
                process_batch_task,
            )


@pytest.fixture
def mock_auth_user():
    """Mock auth user for testing."""
    return {
        "_id": "test-user-id",
        "profile": {
            "firstName": "Test",
            "lastName": "User",
            "timezone": {"timezoneName": "America/Chicago", "offset": 300, "gmtFormat": "CDT"}
        },
        "emails": [{"address": "test@example.com"}]
    }


@pytest.fixture
def sample_csv_correct_order():
    """Sample CSV with correct column order."""
    data = """Date Column,Task,Task Internal ID,Task Description,Time Entry Notes,Hours,Client Internal ID,Client Name,Project Internal ID,Project Title
01/15/2025,Design Homepage,,Homepage design and wireframes,Working on mockups,3.5,client-123,Acme Corp,project-456,Website Redesign
01/16/2025,Code Review,,Review pull requests,Reviewed 5 PRs,2,client-123,Acme Corp,project-456,Website Redesign"""
    return pd.read_csv(io.StringIO(data))


@pytest.fixture
def sample_csv_wrong_order():
    """Sample CSV with wrong column order - simulating the issue where row[0] is task name, row[5] is NaN."""
    data = """Task,Date Column,Task Internal ID,Task Description,Time Entry Notes,Hours,Client Internal ID,Client Name,Project Internal ID,Project Title
Testing,01/15/2025,,Test description,NaN,NaN,client-123,Acme Corp,project-456,Website Redesign
Code Review,01/16/2025,,Review description,NaN,2.5,client-123,Acme Corp,project-456,Website Redesign"""
    return pd.read_csv(io.StringIO(data))


@pytest.fixture
def sample_csv_missing_columns():
    """Sample CSV with missing columns."""
    data = """Date,Task Name,Hours
01/15/2025,Design Homepage,3.5
01/16/2025,Code Review,2"""
    return pd.read_csv(io.StringIO(data))


@pytest.fixture
def sample_csv_with_nan():
    """Sample CSV with NaN values in critical columns."""
    data = """Date Column,Task,Task Internal ID,Task Description,Time Entry Notes,Hours,Client Internal ID,Client Name,Project Internal ID,Project Title
01/15/2025,Testing,,Test description,Testing,NaN,client-123,Acme Corp,project-456,Website Redesign
NaN,Code Review,,Review description,Notes,2,client-123,Acme Corp,project-456,Website Redesign
01/17/2025,NaN,,Description,Notes,1.5,client-123,Acme Corp,project-456,Website Redesign"""
    return pd.read_csv(io.StringIO(data))


class TestInitializeCsvProcessor:
    """Test the initialize_csv_processor task."""
    
    def test_initialize_csv_processor_fills_nan(self, sample_csv_with_nan):
        """Test that NaN values are filled with empty strings."""
        result = initialize_csv_processor(sample_csv_with_nan)
        
        # Check that NaN values are replaced with empty strings
        assert result.isna().sum().sum() == 0
        assert result.iloc[0]["Hours"] == ""
        assert result.iloc[1]["Date Column"] == ""
        assert result.iloc[2]["Task"] == ""


class TestValidateAndCorrectCsv:
    """Test the validate_and_correct_csv task with AI validation."""
    
    @patch('flows.time_trackers_import.load_llm')
    @patch('flows.time_trackers_import.upload_file_to_cloudinary')
    def test_validate_correct_csv(self, mock_upload, mock_llm, sample_csv_correct_order):
        """Test validation of correctly formatted CSV."""
        # Mock LLM response
        mock_llm_instance = Mock()
        mock_llm_instance.with_structured_output.return_value.invoke.return_value = {
            "csv": sample_csv_correct_order.to_csv(sep=",", index=False),
            "reasoning": "CSV is correctly formatted, no changes needed"
        }
        mock_llm.return_value = mock_llm_instance
        
        # Mock cloudinary upload
        mock_upload.return_value = {"secure_url": "https://test.com/file.csv"}
        
        result = validate_and_correct_csv(sample_csv_correct_order, "test-public-id")
        
        assert len(result) == 2
        assert list(result.columns) == list(sample_csv_correct_order.columns)
    


class TestInsertMetadata:
    """Test the insert_metadata_task."""
    
    @patch('flows.time_trackers_import.MongoDBClientManager')
    def test_insert_metadata_success(self, mock_mongo, sample_csv_correct_order, mock_auth_user):
        """Test successful metadata insertion."""
        # Mock MongoDB response
        mock_client = MagicMock()
        mock_mongo.return_value.__enter__.return_value = mock_client
        
        mock_projects = Mock()
        mock_projects.aggregate.return_value = [{
            "_id": "project-456",
            "title": "Website Redesign",
            "orgId": "client-123",
            "org": {"name": "Acme Corp"}
        }]
        mock_client.__getitem__.return_value.__getitem__.return_value = mock_projects
        
        result = insert_metadata_task(sample_csv_correct_order, mock_auth_user, "client-123", "project-456")
        
        # Verify metadata was inserted
        assert result["Client Internal ID"].iloc[0] == "client-123"
        assert result["Client Name"].iloc[0] == "Acme Corp"
        assert result["Project Internal ID"].iloc[0] == "project-456"
        assert result["Project Title"].iloc[0] == "Website Redesign"


class TestProcessSingleRow:
    """Test the process_single_row task."""
    
    @patch('flows.time_trackers_import.get_or_create_task')
    @patch('flows.time_trackers_import.odeserver')
    def test_process_row_with_correct_columns(self, mock_odeserver, mock_get_task, mock_auth_user):
        """Test processing a row with correct column order."""
        # Mock task creation
        mock_get_task.return_value = {"_id": "task-123", "projectId": "project-456"}
        
        # Mock time tracker creation
        mock_odeserver.post.return_value = {
            "ok": True,
            "data": {"_id": "tracker-123"}
        }
        
        row_data = (0, ["01/15/2025", "Design Homepage", "", "Homepage design", "Working on mockups", "3.5", 
                        "client-123", "Acme Corp", "project-456", "Website Redesign"])
        
        result = process_single_row(row_data, 0, mock_auth_user)
        
        assert result["index"] == 0
        assert result["time_tracker_id"] == "tracker-123"
        assert result["hours"] == "3.5"
        
        # Verify the time tracker payload
        tracker_call = mock_odeserver.post.call_args_list[0]
        assert tracker_call[1]["endpoint"] == "time-trackers"
        assert tracker_call[1]["data"]["taskId"] == "task-123"
    
    @patch('flows.time_trackers_import.get_or_create_task')
    @patch('flows.time_trackers_import.odeserver')
    def test_process_row_with_nan_hours(self, mock_odeserver, mock_get_task, mock_auth_user):
        """Test processing a row where hours column contains NaN."""
        # Mock task creation
        mock_get_task.return_value = {"_id": "task-123", "projectId": "project-456"}
        
        row_data = (0, ["01/15/2025", "Testing", "", "Test description", "Notes", "", 
                        "client-123", "Acme Corp", "project-456", "Website Redesign"])
        
        with pytest.raises(ValueError):
            process_single_row(row_data, 0, mock_auth_user)
    
    @patch('flows.time_trackers_import.get_or_create_task')
    @patch('flows.time_trackers_import.odeserver')
    def test_process_row_with_notes(self, mock_odeserver, mock_get_task, mock_auth_user):
        """Test processing a row with notes."""
        # Mock task creation
        mock_get_task.return_value = {"_id": "task-123", "projectId": "project-456"}
        
        # Mock time tracker creation
        mock_odeserver.post.return_value = {"ok": True, "data": {"_id": "tracker-123"}}
        
        row_data = (0, ["01/15/2025", "Design Homepage", "", "Homepage design", "Working on mockups", "3.5", 
                        "client-123", "Acme Corp", "project-456", "Website Redesign"])
        
        result = process_single_row(row_data, 0, mock_auth_user)
        
        assert result["index"] == 0
        assert result["time_tracker_id"] == "tracker-123"
        assert result["hours"] == "3.5"
        
        # Verify time tracker was created
        mock_odeserver.post.assert_called_once()
        tracker_call = mock_odeserver.post.call_args
        assert tracker_call[1]["endpoint"] == "time-trackers"
        assert tracker_call[1]["data"]["taskId"] == "task-123"
        assert tracker_call[1]["data"]["notes"] == "Working on mockups"


class TestGetOrCreateTask:
    """Test the get_or_create_task function."""
    
    @patch('flows.time_trackers_import.MongoDBClientManager')
    def test_get_existing_task(self, mock_mongo, mock_auth_user):
        """Test retrieving an existing task."""
        # Mock MongoDB response
        mock_client = MagicMock()
        mock_mongo.return_value.__enter__.return_value = mock_client
        
        mock_tasks = Mock()
        mock_tasks.find_one.return_value = {
            "_id": "task-123",
            "projectId": "project-456",
            "orgId": "client-123",
            "assignedToUserId": "test-user-id"
        }
        mock_client.__getitem__.return_value.__getitem__.return_value = mock_tasks
        
        row = ["01/15/2025", "Task Name", "task-123", "Description", "Notes", "2", 
               "client-123", "Client", "project-456", "Project"]
        
        result = get_or_create_task(row, have_task_key=1, auth_user=mock_auth_user)
        
        assert result["_id"] == "task-123"
        assert result["projectId"] == "project-456"
    
    @patch('flows.time_trackers_import.create_new_task')
    @patch('flows.time_trackers_import.MongoDBClientManager')
    def test_create_new_task_when_no_key(self, mock_mongo, mock_create_task, mock_auth_user):
        """Test creating a new task when have_task_key is 0."""
        mock_client = MagicMock()
        mock_mongo.return_value.__enter__.return_value = mock_client
        
        mock_create_task.return_value = {"_id": "new-task-123"}
        
        row = ["01/15/2025", "New Task", "", "Description", "Notes", "2", 
               "client-123", "Client", "project-456", "Project"]
        
        result = get_or_create_task(row, have_task_key=0, auth_user=mock_auth_user)
        
        assert result["_id"] == "new-task-123"
        mock_create_task.assert_called_once()


class TestCreateTaskDescriptionMessage:
    """Test the create_task_description_message task."""
    
    @patch('flows.time_trackers_import.send_message')
    def test_create_description_message_with_description(self, mock_send_message):
        """Test creating a description message when description is provided."""
        task_id = "task-123"
        description = "This is a task description"
        project_id = "project-456"
        
        create_task_description_message(task_id, description, project_id)
        
        # Verify send_message was called with correct payload
        mock_send_message.assert_called_once()
        call_args = mock_send_message.call_args
        assert call_args[1]["app"] == "odetask"
        payload = call_args[1]["payload"]
        assert payload["rawText"] == description
        assert payload["text"] == f"<p>{description}</p>"
        assert payload["associatedId"] == task_id
        assert payload["tags"] == [task_id]
        assert payload["projectId"] == project_id
        assert payload["isMarkdown"] == False
    
    @patch('flows.time_trackers_import.send_message')
    def test_create_description_message_with_empty_description(self, mock_send_message):
        """Test that no message is created when description is empty."""
        task_id = "task-123"
        description = ""
        project_id = "project-456"
        
        create_task_description_message(task_id, description, project_id)
        
        # Verify send_message was not called
        mock_send_message.assert_not_called()
    
    @patch('flows.time_trackers_import.send_message')
    def test_create_description_message_with_whitespace_only(self, mock_send_message):
        """Test that no message is created when description is only whitespace."""
        task_id = "task-123"
        description = "   "
        project_id = "project-456"
        
        create_task_description_message(task_id, description, project_id)
        
        # Verify send_message was not called
        mock_send_message.assert_not_called()
    
    @patch('flows.time_trackers_import.send_message')
    def test_create_description_message_handles_errors_gracefully(self, mock_send_message):
        """Test that message creation failures don't raise exceptions."""
        task_id = "task-123"
        description = "Test description"
        project_id = "project-456"
        
        # Make send_message raise an exception
        mock_send_message.side_effect = Exception("Message creation failed")
        
        # Should not raise an exception
        try:
            create_task_description_message(task_id, description, project_id)
        except Exception:
            pytest.fail("create_task_description_message should not raise exceptions")


class TestCreateNewTask:
    """Test the create_new_task function."""
    
    @patch('flows.time_trackers_import.create_task_description_message')
    @patch('flows.time_trackers_import.odeserver')
    def test_create_new_task_without_description_field(self, mock_odeserver, mock_create_message):
        """Test that create_new_task doesn't include description in payload."""
        mock_auth_user = {
            "_id": "user-123",
            "profile": {"timezone": {"offset": 0}},
            "emails": [{"address": "test@test.com"}]
        }
        mock_client = MagicMock()
        
        # Mock OdeServer response
        mock_odeserver.post.return_value = {
            "ok": True,
            "data": {"_id": "task-123", "title": "New Task"}
        }
        
        # Mock the submit method for async message creation
        mock_message_future = Mock()
        mock_create_message.submit.return_value = mock_message_future
        
        row = ["01/15/2025", "New Task", "", "Task description", "Notes", "2", 
               "client-123", "Client", "project-456", "Project"]
        
        result = create_new_task(row, mock_auth_user, mock_client)
        
        # Verify task was created
        assert result["_id"] == "task-123"
        
        # Verify description was NOT in the task payload
        task_payload_call = mock_odeserver.post.call_args_list[0]
        assert task_payload_call[1]["endpoint"] == "tasks"
        task_payload = task_payload_call[1]["data"]
        assert "description" not in task_payload
        
        # Verify description message was submitted asynchronously
        mock_create_message.submit.assert_called_once_with(
            task_id="task-123",
            description="Task description",
            project_id="project-456"
        )
    
    @patch('flows.time_trackers_import.create_task_description_message')
    @patch('flows.time_trackers_import.odeserver')
    def test_create_new_task_with_empty_description(self, mock_odeserver, mock_create_message):
        """Test that no message is created when description is empty."""
        mock_auth_user = {
            "_id": "user-123",
            "profile": {"timezone": {"offset": 0}},
            "emails": [{"address": "test@test.com"}]
        }
        mock_client = MagicMock()
        
        # Mock OdeServer response
        mock_odeserver.post.return_value = {
            "ok": True,
            "data": {"_id": "task-123", "title": "New Task"}
        }
        
        row = ["01/15/2025", "New Task", "", "", "Notes", "2", 
               "client-123", "Client", "project-456", "Project"]
        
        result = create_new_task(row, mock_auth_user, mock_client)
        
        # Verify task was created
        assert result["_id"] == "task-123"
        
        # Verify description message was NOT submitted
        mock_create_message.submit.assert_not_called()


class TestCreateTasksInBulk:
    """Test the create_tasks_in_bulk function."""
    
    @patch('flows.time_trackers_import.create_task_description_message')
    @patch('flows.time_trackers_import.odeserver')
    def test_create_tasks_in_bulk_without_description_field(self, mock_odeserver, mock_create_message):
        """Test that create_tasks_in_bulk doesn't include description in payloads."""
        mock_auth_user = {
            "_id": "user-123",
            "profile": {"timezone": {"offset": 0}},
            "emails": [{"address": "test@test.com"}]
        }
        
        # Mock the submit method for async message creation
        mock_message_future = Mock()
        mock_create_message.submit.return_value = mock_message_future
        
        rows_to_create = [
            (0, ["01/15/2025", "Task 1", "", "Description 1", "Notes 1", "2", 
                 "client-123", "Client", "project-456", "Project"]),
            (1, ["01/16/2025", "Task 2", "", "Description 2", "Notes 2", "3", 
                 "client-123", "Client", "project-456", "Project"])
        ]
        
        # Capture the task IDs that will be generated
        def mock_post_side_effect(endpoint, version=1, data=None, params=None):
            if endpoint == "tasks/mass-upload":
                # Return tasks with the same IDs that were passed in
                created_tasks = [{"_id": task_payload["_id"], "title": task_payload["title"]} 
                                for task_payload in data]
                return {
                    "ok": True,
                    "data": {"tasks": created_tasks}
                }
            return {"ok": True, "data": {}}
        
        mock_odeserver.post.side_effect = mock_post_side_effect
        
        result = create_tasks_in_bulk(rows_to_create, mock_auth_user)
        
        # Verify tasks were created
        assert len(result) == 2
        
        # Verify description was NOT in any task payload
        call_args = mock_odeserver.post.call_args_list[0]
        task_payloads = call_args[1]["data"]
        for payload in task_payloads:
            assert "description" not in payload
        
        # Verify description messages were submitted for both tasks
        assert mock_create_message.submit.call_count == 2
        call_args_list = mock_create_message.submit.call_args_list
        # Check that both calls have the correct structure
        assert call_args_list[0][1]["description"] == "Description 1"
        assert call_args_list[0][1]["project_id"] == "project-456"
        assert call_args_list[1][1]["description"] == "Description 2"
        assert call_args_list[1][1]["project_id"] == "project-456"
    
    @patch('flows.time_trackers_import.create_task_description_message')
    @patch('flows.time_trackers_import.odeserver')
    def test_create_tasks_in_bulk_with_some_empty_descriptions(self, mock_odeserver, mock_create_message):
        """Test that messages are only created for tasks with non-empty descriptions."""
        mock_auth_user = {
            "_id": "user-123",
            "profile": {"timezone": {"offset": 0}},
            "emails": [{"address": "test@test.com"}]
        }
        
        rows_to_create = [
            (0, ["01/15/2025", "Task 1", "", "Description 1", "Notes 1", "2", 
                 "client-123", "Client", "project-456", "Project"]),
            (1, ["01/16/2025", "Task 2", "", "", "Notes 2", "3", 
                 "client-123", "Client", "project-456", "Project"])
        ]
        
        # Capture the task IDs that will be generated
        def mock_post_side_effect(endpoint, version=1, data=None, params=None):
            if endpoint == "tasks/mass-upload":
                # Return tasks with the same IDs that were passed in
                created_tasks = [{"_id": task_payload["_id"], "title": task_payload["title"]} 
                                for task_payload in data]
                return {
                    "ok": True,
                    "data": {"tasks": created_tasks}
                }
            return {"ok": True, "data": {}}
        
        mock_odeserver.post.side_effect = mock_post_side_effect
        
        result = create_tasks_in_bulk(rows_to_create, mock_auth_user)
        
        # Verify only one message was submitted (for task with description)
        assert mock_create_message.submit.call_count == 1
        call_args = mock_create_message.submit.call_args_list[0][1]
        assert call_args["description"] == "Description 1"
        assert call_args["project_id"] == "project-456"


class TestProcessBatch:
    """Test the process_batch_task."""
    
    @patch('flows.time_trackers_import.process_single_row')
    def test_process_batch_success(self, mock_process_row, mock_auth_user):
        """Test successful batch processing."""
        # Mock successful row processing
        mock_future1 = Mock()
        mock_future1.result.return_value = {
            "index": 0,
            "time_tracker_id": "tracker-1",
            "message_id": "message-1",
            "hours": 3.5
        }
        
        mock_future2 = Mock()
        mock_future2.result.return_value = {
            "index": 1,
            "time_tracker_id": "tracker-2",
            "message_id": None,
            "hours": 2
        }
        
        mock_process_row.submit.side_effect = [mock_future1, mock_future2]
        
        batch_rows = [
            (0, ["01/15/2025", "Task 1", "", "Desc 1", "Notes 1", "3.5", "c-1", "Client", "p-1", "Project"]),
            (1, ["01/16/2025", "Task 2", "", "Desc 2", "", "2", "c-1", "Client", "p-1", "Project"])
        ]
        
        with patch('flows.time_trackers_import.wait', return_value=([mock_future1, mock_future2], [])):
            result = process_batch_task(batch_rows, 0, mock_auth_user, 1)
        
        assert result["successful"] == 2
        assert result["failed"] == 0
        assert result["time_trackers_created"] == 2
        assert result["total_hours"] == 5.5
    
    @patch('flows.time_trackers_import.process_single_row')
    def test_process_batch_with_failures(self, mock_process_row, mock_auth_user):
        """Test batch processing with some failures."""
        # Mock one success and one failure
        mock_future1 = Mock()
        mock_future1.result.return_value = {
            "index": 0,
            "time_tracker_id": "tracker-1",
            "message_id": None,
            "hours": 3.5
        }
        
        mock_future2 = Mock()
        mock_future2.result.side_effect = Exception("Processing failed")
        
        mock_process_row.submit.side_effect = [mock_future1, mock_future2]
        
        batch_rows = [
            (0, ["01/15/2025", "Task 1", "", "Desc 1", "Notes 1", "3.5", "c-1", "Client", "p-1", "Project"]),
            (1, ["01/16/2025", "Task 2", "", "Desc 2", "", "invalid", "c-1", "Client", "p-1", "Project"])
        ]
        
        with patch('flows.time_trackers_import.wait', return_value=([mock_future1, mock_future2], [])):
            result = process_batch_task(batch_rows, 0, mock_auth_user, 1)
        
        assert result["successful"] == 1
        assert result["failed"] == 1
        assert result["time_trackers_created"] == 1


class TestTimeTrackersImportFlow:
    """Test the main time_trackers_import flow."""
    
    @patch('flows.time_trackers_import.create_tasks_in_bulk')
    @patch('flows.time_trackers_import.send_emails')
    @patch('flows.time_trackers_import.save_stub')
    @patch('flows.time_trackers_import.upload_file_to_cloudinary')
    @patch('flows.time_trackers_import.process_batch_task')
    @patch('flows.time_trackers_import.insert_metadata_task')
    @patch('flows.time_trackers_import.validate_and_correct_csv')
    @patch('flows.time_trackers_import.initialize_csv_processor')
    @patch('flows.time_trackers_import.fetch_file_from_cloudinary')
    @patch('flows.time_trackers_import.pd.read_csv')
    @patch('flows.time_trackers_import.delete_file')
    @patch('flows.time_trackers_import.get_tt_reporting_emails')
    @patch('tasks.manage_envs.get_omakase_env')
    def test_flow_success(self, mock_get_omakase_env, mock_get_tt_reporting_emails, mock_delete, mock_read_csv, mock_fetch, mock_init, mock_validate, 
                         mock_metadata, mock_batch, mock_upload, mock_save, mock_email, mock_create_tasks_bulk,
                         sample_csv_correct_order, mock_auth_user):
        """Test successful flow execution."""
        # Mock get_omakase_env
        mock_get_omakase_env.return_value = 'test'
        
        # Mock get_tt_reporting_emails
        mock_get_tt_reporting_emails.return_value = []
        
        # Mock file operations
        mock_fetch.return_value = {"secure_url": "https://test.com/file.csv"}
        mock_read_csv.return_value = sample_csv_correct_order
        
        # Mock task submissions
        mock_init.submit.return_value.result.return_value = sample_csv_correct_order
        mock_validate.submit.return_value.result.return_value = sample_csv_correct_order
        mock_metadata.submit.return_value.result.return_value = sample_csv_correct_order
        
        # Mock bulk task creation
        mock_create_tasks_bulk.submit.return_value.result.return_value = {}
        
        # Mock batch processing
        mock_batch_future = Mock()
        mock_batch_future.result.return_value = {
            "successful": 2,
            "failed": 0,
            "time_trackers_created": 2,
            "total_hours": 5.5
        }
        mock_batch.submit.return_value = mock_batch_future
        
        # Mock other operations
        mock_upload.return_value = {"secure_url": "https://test.com/log.txt"}
        mock_save.submit.return_value.result.return_value = None
        mock_email.submit.return_value.result.return_value = None
        
        with patch('flows.time_trackers_import.wait', return_value=([mock_batch_future], [])):
            result = time_trackers_import(
                time_tracker_public_id="test-public-id",
                have_task_key=0,
                project_id="project-456",
                client_id="client-123",
                auth_user=mock_auth_user
            )
        
        assert result["status"] == "success"
        assert result["stats"]["successful"] == 2
        assert result["stats"]["failed"] == 0
        mock_email.submit.assert_called_once()  # Success email sent
    
    @patch('flows.time_trackers_import.generate_error_suggestion')
    @patch('flows.time_trackers_import.send_error_notification')
    @patch('flows.time_trackers_import.save_stub')
    @patch('flows.time_trackers_import.upload_file_to_cloudinary')
    @patch('flows.time_trackers_import.process_batch_task')
    @patch('flows.time_trackers_import.create_tasks_in_bulk')
    @patch('flows.time_trackers_import.insert_metadata_task')
    @patch('flows.time_trackers_import.validate_and_correct_csv')
    @patch('flows.time_trackers_import.initialize_csv_processor')
    @patch('flows.time_trackers_import.fetch_file_from_cloudinary')
    @patch('flows.time_trackers_import.pd.read_csv')
    @patch('flows.time_trackers_import.delete_file')
    @patch('flows.time_trackers_import.get_reporting_emails')
    @patch('flows.time_trackers_import.get_tt_reporting_emails')
    @patch('tasks.manage_envs.get_omakase_env')
    def test_flow_with_failures(self, mock_get_omakase_env, mock_get_tt_reporting_emails, mock_reporting_emails, mock_delete, mock_read_csv, mock_fetch, 
                               mock_init, mock_validate, mock_metadata, mock_create_tasks_bulk, mock_batch, mock_upload, 
                               mock_save, mock_error_notification, mock_suggestion, sample_csv_correct_order, 
                               mock_auth_user):
        """Test flow execution with some failures."""
        # Mock get_omakase_env
        mock_get_omakase_env.return_value = 'test'
        
        # Mock get_tt_reporting_emails
        mock_get_tt_reporting_emails.return_value = []
        
        # Mock file operations
        mock_fetch.return_value = {"secure_url": "https://test.com/file.csv"}
        mock_read_csv.return_value = sample_csv_correct_order
        mock_reporting_emails.return_value = ["admin@example.com"]
        
        # Mock task submissions
        mock_init.submit.return_value.result.return_value = sample_csv_correct_order
        mock_validate.submit.return_value.result.return_value = sample_csv_correct_order
        mock_metadata.submit.return_value.result.return_value = sample_csv_correct_order
        
        # Mock bulk task creation
        mock_create_tasks_bulk.submit.return_value.result.return_value = {}
        
        # Mock batch processing with failures
        mock_batch_future = Mock()
        mock_batch_future.result.return_value = {
            "successful": 1,
            "failed": 1,
            "time_trackers_created": 1,
            "total_hours": 3.5
        }
        mock_batch.submit.return_value = mock_batch_future
        
        # Mock other operations
        mock_upload.return_value = {"secure_url": "https://test.com/log.txt"}
        mock_save.submit.return_value.result.return_value = None
        mock_error_notification.submit.return_value.result.return_value = None
        mock_suggestion.return_value = "Check your CSV format"
        
        with patch('flows.time_trackers_import.wait', return_value=([mock_batch_future], [])):
            with patch('builtins.open', mock=MagicMock()):
                with pytest.raises(RuntimeError, match="Time Tracker Import failed"):
                    time_trackers_import(
                        time_tracker_public_id="test-public-id",
                        have_task_key=0,
                        project_id="project-456",
                        client_id="client-123",
                        auth_user=mock_auth_user
                    )
        
        # Verify error notification was sent
        mock_error_notification.submit.assert_called_once()
        notification_args = mock_error_notification.submit.call_args[1]
        assert notification_args["auth_user"] == mock_auth_user
        assert notification_args["error_context"]["stage"] == "batch processing"
        assert notification_args["error_context"]["failed_rows"] == 1


if __name__ == "__main__":
    pytest.main([__file__, "-v"])