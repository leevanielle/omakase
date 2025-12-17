# Flow Archive

Welcome to the flow archive. 
Flows here are either not in use, or temporarily moved out of service to prioritize other flows.

## Why not just delete?
Some require refactors or have useful logic that may be needed in the future (when we have more data)

Here's the current, updated list of flows that are not used (2025.09.26 JST).

| Flow | File | Reason | Date Archived |
|------|------|--------|---------------|
| Consultant Embedding | consultant_pipeline.py | Not enough data. We use fulltext search on Yuko right now. | 2025.09.26 |
| Questions Embedding | questions_pipeline.py | There are only 76 questions. This was made to support the consultant pipeline | 2025.09.26 |
| Notion Help Center | notion_help_center.py | Yuko no longer uses the Notion Help Center as a tool. I (Danny) have been prioritizing other use cases and problems | 2025.09.26 | 
| OdeTask Metrics Summary | odetask_metrics.py | Currently being reworked by Florian and Eva, this will come back at a later time | 2025.10.13 |
| Tasks V2 Pipeline | tasks_v2_pipeline.py | We use fulltext search on Yuko to search for tasks, not embeddings. | 2025.10.13 |