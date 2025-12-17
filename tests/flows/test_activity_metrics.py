"""
Test file for activity_metrics.py
"""

import pytest
import sys
import os
from unittest.mock import Mock, patch, MagicMock
from datetime import datetime, timezone, timedelta
from pymongo.errors import PyMongoError

# Add parent directory to Python path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', '..'))

from flows.activity_metrics import (
    aggregate_daily_user_activity,
    aggregate_daily_project_activity, 
    aggregate_daily_org_activity,
    activity_metrics,
    DAILY_ACTIVITY_USER_PIPELINE,
    DAILY_ACTIVITY_PROJECT_PIPELINE,
    DAILY_ACTIVITY_ORG_PIPELINE
)


class TestAggregationPipelines:
    """Test the MongoDB aggregation pipeline functions"""
    
    def test_daily_activity_user_pipeline_structure(self):
        """Test that user pipeline has correct structure"""
        start_date = datetime(2025, 1, 1, tzinfo=timezone.utc)
        end_date = datetime(2025, 1, 2, tzinfo=timezone.utc)
        
        pipeline = DAILY_ACTIVITY_USER_PIPELINE(start_date, end_date)
        
        assert len(pipeline) == 4
        # Check first lookup (tasks)
        assert pipeline[0]['$lookup']['from'] == 'tasks'
        assert pipeline[0]['$lookup']['localField'] == '_id'
        assert pipeline[0]['$lookup']['foreignField'] == 'createdBy'
        assert pipeline[0]['$lookup']['as'] == 'tasksCreated'
        
        # Check second lookup (messages)
        assert pipeline[1]['$lookup']['from'] == 'messages'
        assert pipeline[1]['$lookup']['localField'] == '_id'
        assert pipeline[1]['$lookup']['foreignField'] == 'createdBy'
        assert pipeline[1]['$lookup']['as'] == 'messages'
        
        # Check third lookup (timetrackerReports)
        assert pipeline[2]['$lookup']['from'] == 'timetrackerReports'
        assert pipeline[2]['$lookup']['localField'] == '_id'
        assert pipeline[2]['$lookup']['foreignField'] == 'member._id'
        assert pipeline[2]['$lookup']['as'] == 'timetrackerReports'
        
        # Check date filtering in timetrackerReports lookup pipeline
        lookup_pipeline = pipeline[2]['$lookup']['pipeline'][0]
        assert lookup_pipeline['$match']['createdAt']['$lte'] == end_date
        assert lookup_pipeline['$match']['createdAt']['$gt'] == start_date
        
        # Check projection structure
        projection = pipeline[3]['$project']
        assert 'userId' in projection['_id']
        assert 'date' in projection['_id']
        assert 'totalHours' in projection
        assert 'projects' in projection
        assert 'tasks' in projection

    def test_daily_activity_project_pipeline_structure(self):
        """Test that project pipeline has correct structure"""
        start_date = datetime(2025, 1, 1, tzinfo=timezone.utc)
        end_date = datetime(2025, 1, 2, tzinfo=timezone.utc)
        
        pipeline = DAILY_ACTIVITY_PROJECT_PIPELINE(start_date, end_date)
        
        assert len(pipeline) == 3
        # Check initial match stage
        assert pipeline[0]['$match']['isQA'] == False
        assert pipeline[0]['$match']['isActive'] == True
        
        # Check lookup stage
        assert pipeline[1]['$lookup']['from'] == 'timetrackerReports'
        assert pipeline[1]['$lookup']['localField'] == '_id'
        assert pipeline[1]['$lookup']['foreignField'] == 'project._id'
        
        # Check projection structure
        projection = pipeline[2]['$project']
        assert 'projectId' in projection['_id']
        assert 'date' in projection['_id']
        assert 'totalHours' in projection
        assert 'users' in projection
        assert 'tasks' in projection

    def test_daily_activity_org_pipeline_structure(self):
        """Test that org pipeline has correct structure"""
        start_date = datetime(2025, 1, 1, tzinfo=timezone.utc)
        end_date = datetime(2025, 1, 2, tzinfo=timezone.utc)
        
        pipeline = DAILY_ACTIVITY_ORG_PIPELINE(start_date, end_date)
        
        assert len(pipeline) == 3
        # Check initial match stage
        assert pipeline[0]['$match']['isQA'] == False
        assert pipeline[0]['$match']['isActive'] == True
        
        # Check lookup stage
        assert pipeline[1]['$lookup']['from'] == 'timetrackerReports'
        assert pipeline[1]['$lookup']['localField'] == '_id'
        assert pipeline[1]['$lookup']['foreignField'] == 'orgId'
        
        # Check projection structure
        projection = pipeline[2]['$project']
        assert 'orgId' in projection['_id']
        assert 'date' in projection['_id']
        assert 'totalHours' in projection
        assert 'users' in projection
        assert 'projects' in projection
        assert 'tasks' in projection


class TestAggregateDailyUserActivity:
    """Test the aggregate_daily_user_activity function"""
    
    @patch('flows.activity_metrics.MongoDBClientManager')
    def test_aggregate_daily_user_activity_success(self, mock_mongo_manager):
        """Test successful user activity aggregation"""
        # Mock MongoDB collections
        mock_users = Mock()
        mock_activity = Mock()
        mock_v1_db = MagicMock()
        mock_data_db = MagicMock()
        
        mock_v1_db.__getitem__.return_value = mock_users
        mock_data_db.__getitem__.return_value = mock_activity
        
        mock_client = {
            "v1": mock_v1_db,
            "data": mock_data_db
        }
        
        mock_mongo_manager.return_value.__enter__.return_value = mock_client
        
        # Mock aggregation results
        mock_aggregation_results = [
            {
                "_id": {"userId": "user1", "date": datetime(2025, 1, 1, tzinfo=timezone.utc)},
                "totalHours": 8.5,
                "projects": 3,
                "tasks": 5
            },
            {
                "_id": {"userId": "user2", "date": datetime(2025, 1, 1, tzinfo=timezone.utc)},
                "totalHours": 6.0,
                "projects": 2,
                "tasks": 4
            }
        ]
        
        mock_users.count_documents.return_value = 100
        mock_users.aggregate.return_value = mock_aggregation_results
        mock_activity.insert_many.return_value = None
        
        start_date = datetime(2025, 1, 1, tzinfo=timezone.utc)
        end_date = datetime(2025, 1, 2, tzinfo=timezone.utc)
        
        result = aggregate_daily_user_activity(start_date, end_date)
        
        assert result == 2
        mock_users.count_documents.assert_called_once_with({})
        mock_users.aggregate.assert_called_once()
        mock_activity.bulk_write.assert_called_once()

    @patch('flows.activity_metrics.MongoDBClientManager')
    def test_aggregate_daily_user_activity_no_data(self, mock_mongo_manager):
        """Test user activity aggregation with no data"""
        mock_users = Mock()
        mock_activity = Mock()
        mock_v1_db = MagicMock()
        mock_data_db = MagicMock()
        
        mock_v1_db.__getitem__.return_value = mock_users
        mock_data_db.__getitem__.return_value = mock_activity
        
        mock_client = {
            "v1": mock_v1_db,
            "data": mock_data_db
        }
        
        mock_mongo_manager.return_value.__enter__.return_value = mock_client
        
        mock_users.count_documents.return_value = 100
        mock_users.aggregate.return_value = []
        
        start_date = datetime(2025, 1, 1, tzinfo=timezone.utc)
        end_date = datetime(2025, 1, 2, tzinfo=timezone.utc)
        
        result = aggregate_daily_user_activity(start_date, end_date)
        
        assert result == 0
        mock_activity.bulk_write.assert_not_called()

    @patch('flows.activity_metrics.MongoDBClientManager')
    def test_aggregate_daily_user_activity_database_error(self, mock_mongo_manager):
        """Test user activity aggregation with database error"""
        mock_mongo_manager.side_effect = PyMongoError("Database connection failed")
        
        start_date = datetime(2025, 1, 1, tzinfo=timezone.utc)
        end_date = datetime(2025, 1, 2, tzinfo=timezone.utc)
        
        with pytest.raises(PyMongoError):
            aggregate_daily_user_activity(start_date, end_date)


class TestAggregateDailyProjectActivity:
    """Test the aggregate_daily_project_activity function"""
    
    @patch('flows.activity_metrics.MongoDBClientManager')
    def test_aggregate_daily_project_activity_success(self, mock_mongo_manager):
        """Test successful project activity aggregation"""
        mock_projects = Mock()
        mock_activity = Mock()
        mock_v1_db = MagicMock()
        mock_data_db = MagicMock()
        
        mock_v1_db.__getitem__.return_value = mock_projects
        mock_data_db.__getitem__.return_value = mock_activity
        
        mock_client = {
            "v1": mock_v1_db,
            "data": mock_data_db
        }
        
        mock_mongo_manager.return_value.__enter__.return_value = mock_client
        
        mock_aggregation_results = [
            {
                "_id": {"projectId": "project1", "date": datetime(2025, 1, 1, tzinfo=timezone.utc)},
                "totalHours": 12.0,
                "users": 4,
                "tasks": 8
            }
        ]
        
        mock_projects.count_documents.return_value = 50
        mock_projects.aggregate.return_value = mock_aggregation_results
        mock_activity.insert_many.return_value = None
        
        start_date = datetime(2025, 1, 1, tzinfo=timezone.utc)
        end_date = datetime(2025, 1, 2, tzinfo=timezone.utc)
        
        result = aggregate_daily_project_activity(start_date, end_date)
        
        assert result == 1
        mock_projects.count_documents.assert_called_once_with({"isActive": True, "isQA": False})
        mock_projects.aggregate.assert_called_once()
        mock_activity.bulk_write.assert_called_once()

    @patch('flows.activity_metrics.MongoDBClientManager')
    def test_aggregate_daily_project_activity_no_data(self, mock_mongo_manager):
        """Test project activity aggregation with no data"""
        mock_projects = Mock()
        mock_activity = Mock()
        mock_v1_db = MagicMock()
        mock_data_db = MagicMock()
        
        mock_v1_db.__getitem__.return_value = mock_projects
        mock_data_db.__getitem__.return_value = mock_activity
        
        mock_client = {
            "v1": mock_v1_db,
            "data": mock_data_db
        }
        
        mock_mongo_manager.return_value.__enter__.return_value = mock_client
        
        mock_projects.count_documents.return_value = 50
        mock_projects.aggregate.return_value = []
        
        start_date = datetime(2025, 1, 1, tzinfo=timezone.utc)
        end_date = datetime(2025, 1, 2, tzinfo=timezone.utc)
        
        result = aggregate_daily_project_activity(start_date, end_date)
        
        assert result == 0
        mock_activity.bulk_write.assert_not_called()


class TestAggregateDailyOrgActivity:
    """Test the aggregate_daily_org_activity function"""
    
    @patch('flows.activity_metrics.MongoDBClientManager')
    def test_aggregate_daily_org_activity_success(self, mock_mongo_manager):
        """Test successful org activity aggregation"""
        mock_orgs = Mock()
        mock_activity = Mock()
        mock_v1_db = MagicMock()
        mock_data_db = MagicMock()
        
        mock_v1_db.__getitem__.return_value = mock_orgs
        mock_data_db.__getitem__.return_value = mock_activity
        
        mock_client = {
            "v1": mock_v1_db,
            "data": mock_data_db
        }
        
        mock_mongo_manager.return_value.__enter__.return_value = mock_client
        
        mock_aggregation_results = [
            {
                "_id": {"orgId": "org1", "date": datetime(2025, 1, 1, tzinfo=timezone.utc)},
                "totalHours": 24.0,
                "users": 8,
                "projects": 5,
                "tasks": 15
            }
        ]
        
        mock_orgs.count_documents.return_value = 25
        mock_orgs.aggregate.return_value = mock_aggregation_results
        mock_activity.insert_many.return_value = None
        
        start_date = datetime(2025, 1, 1, tzinfo=timezone.utc)
        end_date = datetime(2025, 1, 2, tzinfo=timezone.utc)
        
        result = aggregate_daily_org_activity(start_date, end_date)
        
        assert result == 1
        mock_orgs.count_documents.assert_called_once_with({"isActive": True, "isQA": False})
        mock_orgs.aggregate.assert_called_once()
        mock_activity.bulk_write.assert_called_once()

    @patch('flows.activity_metrics.MongoDBClientManager')
    def test_aggregate_daily_org_activity_no_data(self, mock_mongo_manager):
        """Test org activity aggregation with no data"""
        mock_orgs = Mock()
        mock_activity = Mock()
        mock_v1_db = MagicMock()
        mock_data_db = MagicMock()
        
        mock_v1_db.__getitem__.return_value = mock_orgs
        mock_data_db.__getitem__.return_value = mock_activity
        
        mock_client = {
            "v1": mock_v1_db,
            "data": mock_data_db
        }
        
        mock_mongo_manager.return_value.__enter__.return_value = mock_client
        
        mock_orgs.count_documents.return_value = 25
        mock_orgs.aggregate.return_value = []
        
        start_date = datetime(2025, 1, 1, tzinfo=timezone.utc)
        end_date = datetime(2025, 1, 2, tzinfo=timezone.utc)
        
        result = aggregate_daily_org_activity(start_date, end_date)
        
        assert result == 0
        mock_activity.bulk_write.assert_not_called()


class TestActivityMetricsFlow:
    """Test the main activity_metrics flow function"""
    
    @patch('flows.activity_metrics.save_stub')
    @patch('flows.activity_metrics.aggregate_daily_org_activity')
    @patch('flows.activity_metrics.aggregate_daily_project_activity')
    @patch('flows.activity_metrics.aggregate_daily_user_activity')
    @patch('flows.activity_metrics.MongoDBClientManager')
    def test_activity_metrics_flow_success(self, mock_mongo_manager, mock_user_agg, mock_project_agg, mock_org_agg, mock_save_stub):
        """Test successful activity metrics flow execution"""
        # Mock MongoDB collections
        mock_timetracker_reports = Mock()
        mock_v1_db = MagicMock()
        
        mock_v1_db.__getitem__.return_value = mock_timetracker_reports
        
        mock_client = {
            "v1": mock_v1_db
        }
        
        mock_mongo_manager.return_value.__enter__.return_value = mock_client
        
        # Mock timetracker reports count
        mock_timetracker_reports.count_documents.return_value = 1000
        
        # Mock aggregation results - need to mock the .submit().result() chain
        mock_user_agg.submit.return_value.result.return_value = 50
        mock_project_agg.submit.return_value.result.return_value = 30
        mock_org_agg.submit.return_value.result.return_value = 10
        
        # Mock save_stub
        mock_save_stub.return_value = Mock()
        
        start_date = datetime(2025, 1, 1, tzinfo=timezone.utc)
        end_date = datetime(2025, 1, 2, tzinfo=timezone.utc)
        
        # Execute the flow
        activity_metrics(start_date, end_date)
        
        # Verify timetracker reports count was checked
        mock_timetracker_reports.count_documents.assert_called_once_with({
            "createdAt": {
                "$lte": end_date,
                "$gt": start_date
            }
        })
        
        # Verify all aggregation functions were called with .submit()
        mock_user_agg.submit.assert_called_once_with(start_date=start_date, end_date=end_date)
        mock_project_agg.submit.assert_called_once_with(start_date=start_date, end_date=end_date)
        mock_org_agg.submit.assert_called_once_with(start_date=start_date, end_date=end_date)
        
        # Verify save_stub was called with .submit()
        mock_save_stub.submit.assert_called_once()
        call_args = mock_save_stub.submit.call_args
        assert call_args[1]['collection_name'] == 'activities'
        assert call_args[1]['source'] == 'v1/timetrackerReports'
        assert call_args[1]['target'] == 'data/activities'
        assert call_args[1]['source_total'] == 1000
        assert call_args[1]['target_total'] == 90  # 50 + 30 + 10

    @patch('flows.activity_metrics.save_stub')
    @patch('flows.activity_metrics.aggregate_daily_org_activity')
    @patch('flows.activity_metrics.aggregate_daily_project_activity')
    @patch('flows.activity_metrics.aggregate_daily_user_activity')
    @patch('flows.activity_metrics.MongoDBClientManager')
    def test_activity_metrics_flow_with_default_dates(self, mock_mongo_manager, mock_user_agg, mock_project_agg, mock_org_agg, mock_save_stub):
        """Test activity metrics flow with default date parameters"""
        # Mock MongoDB collections
        mock_timetracker_reports = Mock()
        mock_v1_db = MagicMock()
        
        mock_v1_db.__getitem__.return_value = mock_timetracker_reports
        
        mock_client = {
            "v1": mock_v1_db
        }
        
        mock_mongo_manager.return_value.__enter__.return_value = mock_client
        
        # Mock timetracker reports count
        mock_timetracker_reports.count_documents.return_value = 500
        
        # Mock aggregation results - need to mock the .submit().result() chain
        mock_user_agg.submit.return_value.result.return_value = 25
        mock_project_agg.submit.return_value.result.return_value = 15
        mock_org_agg.submit.return_value.result.return_value = 5
        
        # Mock save_stub
        mock_save_stub.return_value = Mock()
        
        # Execute the flow with default parameters
        activity_metrics()
        
        # Verify all functions were called with .submit()
        mock_user_agg.submit.assert_called_once()
        mock_project_agg.submit.assert_called_once()
        mock_org_agg.submit.assert_called_once()
        mock_save_stub.submit.assert_called_once()



class TestActivityMetricsIntegration:
    """Integration tests for activity metrics"""
    
    @patch('flows.activity_metrics.MongoDBClientManager')
    def test_pipeline_data_structure_consistency(self, mock_mongo_manager):
        """Test that pipeline data structures are consistent across all three types"""
        start_date = datetime(2025, 1, 1, tzinfo=timezone.utc)
        end_date = datetime(2025, 1, 2, tzinfo=timezone.utc)
        
        user_pipeline = DAILY_ACTIVITY_USER_PIPELINE(start_date, end_date)
        project_pipeline = DAILY_ACTIVITY_PROJECT_PIPELINE(start_date, end_date)
        org_pipeline = DAILY_ACTIVITY_ORG_PIPELINE(start_date, end_date)
        
        # Check user pipeline has 4 stages with timetrackerReports lookup
        user_lookup_stage = user_pipeline[2]  # Third stage is timetrackerReports lookup
        assert '$lookup' in user_lookup_stage
        user_lookup_pipeline = user_lookup_stage['$lookup']['pipeline'][0]
        assert user_lookup_pipeline['$match']['createdAt']['$lte'] == end_date
        assert user_lookup_pipeline['$match']['createdAt']['$gt'] == start_date
        
        # Check project pipeline has 3 stages with timetrackerReports lookup
        project_lookup_stage = project_pipeline[1]  # Second stage is timetrackerReports lookup
        assert '$lookup' in project_lookup_stage
        project_lookup_pipeline = project_lookup_stage['$lookup']['pipeline'][0]
        assert project_lookup_pipeline['$match']['createdAt']['$lte'] == end_date
        assert project_lookup_pipeline['$match']['createdAt']['$gt'] == start_date
        
        # Check org pipeline has 3 stages with timetrackerReports lookup
        org_lookup_stage = org_pipeline[1]  # Second stage is timetrackerReports lookup
        assert '$lookup' in org_lookup_stage
        org_lookup_pipeline = org_lookup_stage['$lookup']['pipeline'][0]
        assert org_lookup_pipeline['$match']['createdAt']['$lte'] == end_date
        assert org_lookup_pipeline['$match']['createdAt']['$gt'] == start_date
        
        # All pipelines should calculate totalHours the same way
        user_projection = user_pipeline[3]['$project']  # Fourth stage is projection
        project_projection = project_pipeline[2]['$project']  # Third stage is projection
        org_projection = org_pipeline[2]['$project']  # Third stage is projection
        
        for projection in [user_projection, project_projection, org_projection]:
            assert 'totalHours' in projection
            # totalHours should be calculated as sum divided by 3600
            assert projection['totalHours']['$round'][0]['$divide'][1] == 3600

    def test_pipeline_lambda_functions(self):
        """Test that pipeline lambda functions work correctly"""
        start_date = datetime(2025, 1, 1, tzinfo=timezone.utc)
        end_date = datetime(2025, 1, 2, tzinfo=timezone.utc)
        
        # Test that lambda functions return different pipelines for different dates
        user_pipeline_1 = DAILY_ACTIVITY_USER_PIPELINE(start_date, end_date)
        user_pipeline_2 = DAILY_ACTIVITY_USER_PIPELINE(
            start_date + timedelta(days=1), 
            end_date + timedelta(days=1)
        )
        
        # The pipelines should be different due to different dates
        assert user_pipeline_1 != user_pipeline_2
        
        # But the structure should be the same
        assert len(user_pipeline_1) == len(user_pipeline_2)
        assert user_pipeline_1[0]['$lookup']['from'] == user_pipeline_2[0]['$lookup']['from']


class TestEdgeCases:
    """Test edge cases and error conditions"""
    
    def test_pipeline_with_same_start_end_date(self):
        """Test pipeline behavior when start and end dates are the same"""
        same_date = datetime(2025, 1, 1, tzinfo=timezone.utc)
        
        user_pipeline = DAILY_ACTIVITY_USER_PIPELINE(same_date, same_date)
        
        # Should still create valid pipeline structure
        assert len(user_pipeline) == 4
        assert '$lookup' in user_pipeline[0]  # tasks lookup
        assert '$lookup' in user_pipeline[1]  # messages lookup
        assert '$lookup' in user_pipeline[2]  # timetrackerReports lookup
        assert '$project' in user_pipeline[3]  # projection
        
        # Date filtering should still work (though no data would match)
        lookup_pipeline = user_pipeline[2]['$lookup']['pipeline'][0]  # timetrackerReports lookup
        assert lookup_pipeline['$match']['createdAt']['$lte'] == same_date
        assert lookup_pipeline['$match']['createdAt']['$gt'] == same_date

    def test_pipeline_with_future_dates(self):
        """Test pipeline behavior with future dates"""
        future_start = datetime(2030, 1, 1, tzinfo=timezone.utc)
        future_end = datetime(2030, 1, 2, tzinfo=timezone.utc)
        
        user_pipeline = DAILY_ACTIVITY_USER_PIPELINE(future_start, future_end)
        
        # Should create valid pipeline structure
        assert len(user_pipeline) == 4
        lookup_pipeline = user_pipeline[2]['$lookup']['pipeline'][0]  # timetrackerReports lookup
        assert lookup_pipeline['$match']['createdAt']['$lte'] == future_end
        assert lookup_pipeline['$match']['createdAt']['$gt'] == future_start

    @patch('flows.activity_metrics.MongoDBClientManager')
    def test_aggregation_with_empty_collections(self, mock_mongo_manager):
        """Test aggregation when source collections are empty"""
        mock_users = Mock()
        mock_activity = Mock()
        mock_v1_db = MagicMock()
        mock_data_db = MagicMock()
        
        mock_v1_db.__getitem__.return_value = mock_users
        mock_data_db.__getitem__.return_value = mock_activity
        
        mock_client = {
            "v1": mock_v1_db,
            "data": mock_data_db
        }
        
        mock_mongo_manager.return_value.__enter__.return_value = mock_client
        
        # Empty collections
        mock_users.count_documents.return_value = 0
        mock_users.aggregate.return_value = []
        
        start_date = datetime(2025, 1, 1, tzinfo=timezone.utc)
        end_date = datetime(2025, 1, 2, tzinfo=timezone.utc)
        
        result = aggregate_daily_user_activity(start_date, end_date)
        
        assert result == 0
        mock_activity.bulk_write.assert_not_called()
