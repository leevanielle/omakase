from loguru import logger # `logger` is preferred over native Python's `print`
import time
from prefect import task
from utils.flow_utils import flow
from tasks.manage_envs import get_omakase_env
from datetime import datetime, timedelta, timezone
from tasks.mongodb_client import MongoDBClientManager, save_stub
from pymongo import UpdateOne

CURRENT_ENV = get_omakase_env('CURRENT_ENV', 'alpha')

DAILY_ACTIVITY_USER_PIPELINE = lambda start_date, end_date: [
    {
        '$lookup': {
            'from': 'tasks', 
            'localField': '_id', 
            'foreignField': 'createdBy', 
            'as': 'tasksCreated', 
            'pipeline': [
                {
                    '$match': {
                        'createdAt': {
                            '$gt': start_date,
                            '$lte': end_date
                        }
                    }
                }, {
                    '$project': {
                        '_id': 1, 
                        'createdAt': 1
                    }
                }
            ]
        }
    }, {
        '$lookup': {
            'from': 'messages', 
            'localField': '_id', 
            'foreignField': 'createdBy', 
            'as': 'messages', 
            'pipeline': [
                {
                    '$match': {
                        'createdAt': {
                            '$gt': start_date,
                            '$lte': end_date
                        }
                    }
                }, {
                    '$project': {
                        '_id': 1, 
                        'createdAt': 1
                    }
                }
            ]
        }
    }, {
        '$lookup': {
            'from': 'timetrackerReports', 
            'localField': '_id', 
            'foreignField': 'member._id', 
            'as': 'timetrackerReports', 
            'pipeline': [
                {
                    '$match': {
                        'createdAt': {
                            '$gt': start_date,
                            '$lte': end_date
                        }
                    }
                }, {
                    '$project': {
                        'createdAt': 1, 
                        'timeTracker.accumulative': 1, 
                        'project._id': 1, 
                        'project.title': 1, 
                        'task._id': 1, 
                        'task.title': 1
                    }
                }
            ]
        }
    }, {
        '$project': {
            '_id': {
                'userId': '$_id', 
                'date': end_date
            }, 
            'tasksCreated': {
                '$size': '$tasksCreated'
            }, 
            'messagesSent': {
                '$size': '$messages'
            }, 
            'totalHours': {
                '$round': [
                    {
                        '$divide': [
                            {
                                '$sum': '$timetrackerReports.timeTracker.accumulative'
                            }, 3600
                        ]
                    }, 2
                ]
            }, 
            'projects': {
                'count': {
                    '$size': {
                        '$setUnion': [
                            {
                                '$map': {
                                    'input': '$timetrackerReports.project', 
                                    'as': 'p', 
                                    'in': '$$p._id'
                                }
                            }
                        ]
                    }
                }, 
                'data': {
                    '$setUnion': [
                        {
                            '$map': {
                                'input': '$timetrackerReports.project', 
                                'as': 'p', 
                                'in': {
                                    '_id': '$$p._id', 
                                    'title': '$$p.title'
                                }
                            }
                        }
                    ]
                }
            }, 
            'tasks': {
                'count': {
                    '$size': {
                        '$setUnion': [
                            {
                                '$map': {
                                    'input': '$timetrackerReports.task', 
                                    'as': 't', 
                                    'in': '$$t._id'
                                }
                            }
                        ]
                    }
                }, 
                'data': {
                    '$setUnion': [
                        {
                            '$map': {
                                'input': '$timetrackerReports.task', 
                                'as': 't', 
                                'in': {
                                    '_id': '$$t._id', 
                                    'title': '$$t.title'
                                }
                            }
                        }
                    ]
                }
            }
        }
    }
]

DAILY_ACTIVITY_PROJECT_PIPELINE = lambda start_date, end_date: [
    {
        '$match': {
            'isQA': False, 
            'isActive': True
        }
    },
    {
        '$lookup': {
            'from': 'timetrackerReports', 
            'localField': '_id', 
            'foreignField': 'project._id', 
            'as': 'timetrackerReports', 
            'pipeline': [
                {
                    '$match': {
                        'createdAt': {
                            '$lte': end_date, 
                            '$gt': start_date
                        }
                    }
                }
            ]
        }
    }, {
        '$project': {
            '_id': {
                'projectId': '$_id', 
                'date': end_date
            }, 
            'totalHours': {
                '$round': [
                    {
                        '$divide': [
                            {
                                '$sum': '$timetrackerReports.timeTracker.accumulative'
                            }, 3600
                        ]
                    }, 2
                ]
            }, 
            'users': {
                '$size': {
                    '$setUnion': '$timetrackerReports.member._id'
                }
            }, 
            'tasks': {
                '$size': {
                    '$setUnion': '$timetrackerReports.task._id'
                }
            }
        }
    }
]

DAILY_ACTIVITY_ORG_PIPELINE = lambda start_date, end_date: [
    {
        '$match': {
            'isQA': False, 
            'isActive': True
        }
    },
    {
        '$lookup': {
            'from': 'timetrackerReports', 
            'localField': '_id', 
            'foreignField': 'orgId', 
            'as': 'timetrackerReports', 
            'pipeline': [
                {
                    '$match': {
                        'createdAt': {
                            '$lte': end_date, 
                            '$gt': start_date
                        }
                    }
                }
            ]
        }
    }, {
        '$project': {
            '_id': {
                'orgId': '$_id', 
                'date': end_date
            }, 
            'totalHours': {
                '$round': [
                    {
                        '$divide': [
                            {
                                '$sum': '$timetrackerReports.timeTracker.accumulative'
                            }, 3600
                        ]
                    }, 2
                ]
            }, 
            'users': {
                '$size': {
                    '$setUnion': '$timetrackerReports.member._id'
                }
            }, 
            'projects': {
                '$size': {
                    '$setUnion': '$timetrackerReports.project._id'
                }
            },
            'tasks': {
                '$size': {
                    '$setUnion': '$timetrackerReports.task._id'
                }
            }
        }
    }
]

@task(name="aggregate_daily_user_activity")
def aggregate_daily_user_activity(start_date, end_date) -> int:
    with MongoDBClientManager() as client:
        Users = client["v1"]["users"]
        Activities = client["data"]["activities"]
        total_users = Users.count_documents({})
        logger.info(f"👥 Total users: {total_users}")

        activity_aggregation_results = list(Users.aggregate(DAILY_ACTIVITY_USER_PIPELINE(start_date, end_date)))

        # Each document looks like this, before getting inserted
        # {
        #     "_id": {
        #         "userId": user_id,
        #         "date": datetime
        #     },
        #     "tasksCreated": int,
        #     "messagesSent": int,
        #     "totalHours": float,
        #     "projects": {
        #         "count": int,
        #         "data": [
        #           {
        #             "_id": project_id,
        #             "title": project_title
        #           },
        #           ...
        #         ]
        #     },
        #     "tasks": {
        #         "count": int,
        #         "data": [
        #           {
        #             "_id": task_id,
        #             "title": task_title
        #           },
        #           ...
        #         ]
        #     }
        # }

        if activity_aggregation_results:
            bulk_operations = [
                UpdateOne(
                    {"_id": record["_id"]},
                    {"$set": record},
                    upsert=True
                )
                for record in activity_aggregation_results
            ]
            result = Activities.bulk_write(bulk_operations)
            logger.info(f"📊 Upserted {result.upserted_count} new daily activity records for users, updated {result.modified_count} existing records")
        else:
            logger.warning("⚠️ No activity data found for the specified date range")

        return len(activity_aggregation_results) if activity_aggregation_results else 0


@task(name="aggregate_daily_project_activity")
def aggregate_daily_project_activity(start_date, end_date) -> int:
    with MongoDBClientManager() as client:
        Projects = client["v1"]["projects"]
        Activities = client["data"]["activities"]
        total_projects = Projects.count_documents({"isActive": True, "isQA": False})
        logger.info(f"👥 Total projects: {total_projects}")

        activity_aggregation_results = list(Projects.aggregate(DAILY_ACTIVITY_PROJECT_PIPELINE(start_date, end_date)))

        # Each document looks like this, before getting inserted
        # {
        # "_id": {
        #     "projectId": str,
        #     "date": {
        #     "$date": datetime-string
        #     }
        # },
        # "totalHours": float,
        # "users": int,
        # "tasks": int
        # }

        if activity_aggregation_results:
            bulk_operations = [
                UpdateOne(
                    {"_id": record["_id"]},
                    {"$set": record},
                    upsert=True
                )
                for record in activity_aggregation_results
            ]
            result = Activities.bulk_write(bulk_operations)
            logger.info(f"📊 Upserted {result.upserted_count} new daily activity records for projects, updated {result.modified_count} existing records")
        else:
            logger.warning("⚠️ No activity data found for the specified date range")

        return len(activity_aggregation_results) if activity_aggregation_results else 0


@task(name="aggregate_daily_org_activity")
def aggregate_daily_org_activity(start_date, end_date) -> int:
    with MongoDBClientManager() as client:
        Orgs = client["v1"]["orgs"]
        Activities = client["data"]["activities"]
        total_orgs = Orgs.count_documents({"isActive": True, "isQA": False})
        logger.info(f"👥 Total orgs: {total_orgs}")

        activity_aggregation_results = list(Orgs.aggregate(DAILY_ACTIVITY_ORG_PIPELINE(start_date, end_date)))

        # Each document looks like this, before getting inserted
        # {
        # "_id": {
        #     "orgId": str,
        #     "date": {
        #     "$date": datetime-string
        #     }
        # },
        # "totalHours": float,
        # "users": int,
        # "projects": int,
        # "tasks": int
        # }

        if activity_aggregation_results:
            bulk_operations = [
                UpdateOne(
                    {"_id": record["_id"]},
                    {"$set": record},
                    upsert=True
                )
                for record in activity_aggregation_results
            ]
            result = Activities.bulk_write(bulk_operations)
            logger.info(f"📊 Upserted {result.upserted_count} new daily activity records for orgs, updated {result.modified_count} existing records")
        else:
            logger.warning("⚠️ No activity data found for the specified date range")

        return len(activity_aggregation_results) if activity_aggregation_results else 0


@flow(name="activity_metrics", timeout_seconds=180)
def activity_metrics(
    start_date=(datetime.now(timezone.utc) - timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0),
    end_date=datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0),
):
    logger.info("🎬 Starting flow: activity_metrics")
    logger.info(f"🕒 Processing data from {start_date} to {end_date}")

    # Step 1: Get number of timetrackerReports for the given date range
    with MongoDBClientManager() as client:
        TimetrackerReports = client["v1"]["timetrackerReports"]
        total_timetracker_reports = TimetrackerReports.count_documents({
            "createdAt": {
                "$lte": end_date, 
                "$gt": start_date
            }
        })
        logger.info(f"🧾 Total timetracker reports: {total_timetracker_reports}")

    # Step 2: Aggregate daily activity for users, projects, and orgs in parallel
    start_time = time.time()
    
    futures = [
        aggregate_daily_user_activity.submit(start_date=start_date, end_date=end_date),
        aggregate_daily_project_activity.submit(start_date=start_date, end_date=end_date), 
        aggregate_daily_org_activity.submit(start_date=start_date, end_date=end_date)
    ]
    
    user_aggregation_results, project_aggregation_results, org_aggregation_results = [
        future.result() for future in futures
    ]
    
    end_time = time.time()
    logger.info(f"🧾 Total aggregation time: {end_time - start_time} seconds")

    activity_aggregation_results = user_aggregation_results + project_aggregation_results + org_aggregation_results

    # Step 3: Save stub
    save_stub.submit(
        collection_name="activities",
        source="v1/timetrackerReports",
        target="data/activities",
        source_total=total_timetracker_reports,
        target_total=activity_aggregation_results,
        data={
            "users": user_aggregation_results,
            "projects": project_aggregation_results,
            "orgs": org_aggregation_results,
            "processingTimeMs": (end_time - start_time) * 1000
        }
    ).result()


def local():
    # Generate historical data, YTD.
    present_day = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
    starting_day = datetime(2025, 8, 26, tzinfo=timezone.utc)

    while starting_day < present_day:
        activity_metrics(start_date=starting_day, end_date=starting_day + timedelta(days=1))
        starting_day += timedelta(days=1)

    # activity_metrics(start_date=datetime(2025, 8, 30, tzinfo=timezone.utc), end_date=datetime(2025, 8, 31, tzinfo=timezone.utc))

if __name__ == "__main__":
    local()
