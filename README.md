# Repository Coverage

[Full report](https://htmlpreview.github.io/?https://github.com/botify-labs/simpleflow/blob/python-coverage-comment-action-data/htmlcov/index.html)

| Name                                                  |    Stmts |     Miss |   Branch |   BrPart |   Cover |   Missing |
|------------------------------------------------------ | -------: | -------: | -------: | -------: | ------: | --------: |
| simpleflow/\_\_init\_\_.py                            |       12 |        2 |        0 |        0 |     83% |     12-14 |
| simpleflow/\_\_main\_\_.py                            |        4 |        4 |        2 |        0 |      0% |       1-6 |
| simpleflow/\_decorators.py                            |       11 |        4 |        0 |        0 |     64% |     14-21 |
| simpleflow/activity.py                                |       63 |        6 |        6 |        2 |     88% |21, 127, 137, 145, 160-161 |
| simpleflow/base.py                                    |        9 |        2 |        0 |        0 |     78% |    22, 25 |
| simpleflow/boto3\_utils.py                            |       25 |        0 |        6 |        0 |    100% |           |
| simpleflow/canvas.py                                  |      176 |       10 |       72 |       10 |     92% |28-\>exit, 34, 36, 60-\>59, 73, 105, 132, 142, 179, 196, 259, 280 |
| simpleflow/command.py                                 |      443 |      163 |      114 |       23 |     56% |52, 61, 82-84, 101-104, 109, 116, 138-140, 193-\>196, 197-202, 205, 208, 241-242, 257-271, 275, 290, 315, 348, 375, 414-459, 508-528, 543-562, 581, 597-599, 643-654, 678, 685-686, 777, 781, 784-\>787, 788-804, 808-\>821, 811, 819, 881-884, 886, 916-917, 921, 926-928, 950, 960, 975-1003, 1013-1014, 1018-1019 |
| simpleflow/constants.py                               |       18 |        0 |        0 |        0 |    100% |           |
| simpleflow/dispatch/\_\_init\_\_.py                   |        3 |        0 |        0 |        0 |    100% |           |
| simpleflow/dispatch/by\_module.py                     |       15 |       10 |        2 |        0 |     29% |12-13, 23-31 |
| simpleflow/dispatch/dry\_run.py                       |        6 |        2 |        0 |        0 |     67% |     5, 10 |
| simpleflow/dispatch/dynamic\_dispatcher.py            |       15 |        1 |        2 |        1 |     88% |        39 |
| simpleflow/dispatch/exceptions.py                     |        3 |        0 |        0 |        0 |    100% |           |
| simpleflow/dispatch/from\_task\_registry.py           |        9 |        4 |        0 |        0 |     56% |22-23, 34, 45 |
| simpleflow/download.py                                |       57 |        6 |        8 |        2 |     88% |34, 53, 70-75 |
| simpleflow/exceptions.py                              |       85 |        7 |       14 |        1 |     92% |32, 53, 96, 112, 147, 150, 153 |
| simpleflow/execute.py                                 |      204 |       90 |       62 |        6 |     52% |87, 90, 94, 119-121, 154-157, 214, 218-220, 309-433, 437 |
| simpleflow/executor.py                                |       74 |       16 |        2 |        0 |     79% |58, 85, 93, 96, 104, 140, 144, 148, 152, 161, 165, 169, 173, 177, 181, 185 |
| simpleflow/format.py                                  |      129 |       16 |       40 |        2 |     88% |66-67, 107-113, 116-117, 134-137, 140-141, 176 |
| simpleflow/futures.py                                 |       74 |        3 |        8 |        2 |     94% |36, 88, 108 |
| simpleflow/history.py                                 |      276 |       39 |      126 |       21 |     83% |51, 87, 90, 104, 111, 118, 247, 273-\>exit, 345, 407, 426, 437-\>exit, 472, 511, 523, 534, 562, 579-588, 590-597, 611-612, 637, 650-682, 702-\>exit, 762-\>exit, 765-770, 807-\>805, 809-\>exit, 814-\>exit |
| simpleflow/job/\_\_init\_\_.py                        |        0 |        0 |        0 |        0 |    100% |           |
| simpleflow/local/\_\_init\_\_.py                      |        1 |        0 |        0 |        0 |    100% |           |
| simpleflow/local/executor.py                          |      138 |       24 |       34 |        6 |     80% |40-44, 59, 90, 103-106, 114, 155, 198, 204-213, 216, 220 |
| simpleflow/log.py                                     |       64 |       19 |       14 |        3 |     69% |32-46, 95-\>97, 99-106, 135-144, 153-154, 160-171 |
| simpleflow/logging\_context.py                        |       12 |        0 |        2 |        0 |    100% |           |
| simpleflow/marker.py                                  |        7 |        1 |        0 |        0 |     86% |        10 |
| simpleflow/metrology.py                               |      112 |        7 |       24 |        8 |     89% |29, 87, 94, 109-\>111, 116, 132, 147, 164, 170-\>169 |
| simpleflow/process/\_\_init\_\_.py                    |        2 |        0 |        0 |        0 |    100% |           |
| simpleflow/process/\_named\_mixin.py                  |       33 |        8 |        4 |        1 |     70% |53, 57, 70-75 |
| simpleflow/process/\_supervisor.py                    |      102 |       78 |       28 |        0 |     18% |24-31, 78-91, 99-104, 108-124, 131-145, 153-180, 191-202, 209-211, 217-219, 222-228 |
| simpleflow/registry.py                                |       10 |        0 |        0 |        0 |    100% |           |
| simpleflow/runtime/\_\_init\_\_.py                    |        5 |        0 |        0 |        0 |    100% |           |
| simpleflow/settings/\_\_init\_\_.py                   |       38 |        3 |        4 |        0 |     88% |     24-26 |
| simpleflow/settings/base.py                           |       52 |        3 |       10 |        3 |     90% |26, 28, 43 |
| simpleflow/settings/default.py                        |       24 |        0 |        0 |        0 |    100% |           |
| simpleflow/signal.py                                  |        7 |        0 |        0 |        0 |    100% |           |
| simpleflow/step/\_\_init\_\_.py                       |        0 |        0 |        0 |        0 |    100% |           |
| simpleflow/step/constants.py                          |        6 |        0 |        0 |        0 |    100% |           |
| simpleflow/step/submittable.py                        |       59 |        5 |       18 |        4 |     88% |58, 81-82, 117, 121 |
| simpleflow/step/tasks.py                              |       27 |        0 |        4 |        0 |    100% |           |
| simpleflow/step/utils.py                              |       29 |        1 |       12 |        2 |     93% |42, 56-\>55 |
| simpleflow/step/workflow.py                           |       85 |        5 |       26 |        7 |     89% |32, 56-\>exit, 75-\>exit, 92-\>94, 96, 103, 119, 138-\>140, 141-\>156, 149 |
| simpleflow/storage.py                                 |       72 |        6 |       24 |        6 |     88% |27, 50, 69, 103, 105, 115 |
| simpleflow/swf/\_\_init\_\_.py                        |        0 |        0 |        0 |        0 |    100% |           |
| simpleflow/swf/constants.py                           |       10 |        3 |        2 |        1 |     67% |     13-15 |
| simpleflow/swf/executor.py                            |      719 |      115 |      304 |       51 |     81% |73-79, 88-94, 117-129, 218, 235, 254, 281, 291, 308-310, 323, 325, 352, 369, 373-\>381, 390, 392-\>395, 406, 413-\>421, 432, 435, 447-\>455, 458-459, 485, 488-\>487, 494-\>493, 533, 540, 560, 659, 680, 734-735, 740, 741-\>743, 749-751, 760-\>798, 770-772, 777-778, 783, 794, 796, 956-\>962, 970-\>972, 1023, 1045, 1047, 1063-1075, 1092-1093, 1097-1098, 1126, 1134-1140, 1153-\>1156, 1160-\>1162, 1164-1181, 1252-1253, 1258-1259, 1262, 1277, 1347-1348, 1361, 1378, 1408-1413, 1424, 1432, 1437-1464, 1467 |
| simpleflow/swf/helpers.py                             |      103 |       33 |       28 |        2 |     67% |36, 53-55, 61-69, 73-81, 85-93, 97-101, 115-128, 161, 183-190 |
| simpleflow/swf/mapper/\_\_init\_\_.py                 |        0 |        0 |        0 |        0 |    100% |           |
| simpleflow/swf/mapper/actors/\_\_init\_\_.py          |        3 |        0 |        0 |        0 |    100% |           |
| simpleflow/swf/mapper/actors/core.py                  |       16 |        1 |        2 |        1 |     89% |        29 |
| simpleflow/swf/mapper/actors/decider.py               |       59 |       22 |       12 |        2 |     58% |50, 57-65, 91-92, 105-129 |
| simpleflow/swf/mapper/actors/worker.py                |       84 |       26 |       16 |        0 |     68% |57-72, 85-96, 111-122, 190 |
| simpleflow/swf/mapper/constants.py                    |        4 |        0 |        0 |        0 |    100% |           |
| simpleflow/swf/mapper/core.py                         |      126 |       39 |       26 |        6 |     62% |31, 34, 59-\>63, 90, 95, 98-\>103, 124-158, 169-177, 203, 212, 221, 261-264, 310-319, 373-376, 429-432, 445-449, 462-465, 478-483, 497-507 |
| simpleflow/swf/mapper/exceptions.py                   |      136 |       15 |       42 |       12 |     84% |77-82, 88, 145, 149, 152, 164, 187, 231, 300, 311-\>314, 332, 340, 346 |
| simpleflow/swf/mapper/models/\_\_init\_\_.py          |        5 |        0 |        0 |        0 |    100% |           |
| simpleflow/swf/mapper/models/activity.py              |       85 |       19 |        6 |        0 |     73% |120-126, 191-198, 210, 213-216, 219 |
| simpleflow/swf/mapper/models/base.py                  |       47 |        8 |        0 |        0 |     83% |25, 43, 47, 51, 57, 80-81, 104 |
| simpleflow/swf/mapper/models/decision/\_\_init\_\_.py |        4 |        0 |        0 |        0 |    100% |           |
| simpleflow/swf/mapper/models/decision/base.py         |       30 |        1 |       10 |        2 |     92% |43-\>exit, 58 |
| simpleflow/swf/mapper/models/decision/marker.py       |       11 |        0 |        2 |        0 |    100% |           |
| simpleflow/swf/mapper/models/decision/task.py         |       18 |        2 |        6 |        1 |     88% |    21, 58 |
| simpleflow/swf/mapper/models/decision/timer.py        |       14 |        1 |        2 |        0 |     94% |        40 |
| simpleflow/swf/mapper/models/decision/workflow.py     |       47 |        8 |       12 |        4 |     73% |83-86, 132-\>134, 135, 171-174, 194-\>196, 197 |
| simpleflow/swf/mapper/models/domain.py                |       76 |       14 |        8 |        2 |     79% |86-91, 128-\>130, 141, 157-160, 185-188, 192, 195 |
| simpleflow/swf/mapper/models/event/\_\_init\_\_.py    |        8 |        0 |        0 |        0 |    100% |           |
| simpleflow/swf/mapper/models/event/base.py            |       56 |        2 |        4 |        0 |     97% |    64, 76 |
| simpleflow/swf/mapper/models/event/compiler.py        |       25 |        8 |        4 |        0 |     59% |64-68, 71, 76, 86-89 |
| simpleflow/swf/mapper/models/event/factory.py         |       39 |        5 |        4 |        1 |     86% |113, 143-148 |
| simpleflow/swf/mapper/models/event/marker.py          |       13 |        0 |        0 |        0 |    100% |           |
| simpleflow/swf/mapper/models/event/task.py            |       65 |        0 |        0 |        0 |    100% |           |
| simpleflow/swf/mapper/models/event/timer.py           |       15 |        0 |        0 |        0 |    100% |           |
| simpleflow/swf/mapper/models/event/workflow.py        |       66 |        0 |        0 |        0 |    100% |           |
| simpleflow/swf/mapper/models/history/\_\_init\_\_.py  |        1 |        0 |        0 |        0 |    100% |           |
| simpleflow/swf/mapper/models/history/base.py          |       85 |       30 |       18 |        0 |     59% |86-89, 112, 119-121, 126, 133-135, 166, 170-171, 176-188, 199-211, 219 |
| simpleflow/swf/mapper/models/history/builder.py       |      250 |       10 |       66 |       18 |     91% |100-\>103, 177-\>180, 180-\>183, 220-\>223, 316, 357-\>359, 359-\>361, 394-395, 415, 429-\>432, 694, 697, 720-\>726, 729-743, 747-\>749, 789-\>791, 792, 828-\>830, 884 |
| simpleflow/swf/mapper/models/workflow.py              |      190 |       31 |       32 |       10 |     79% |132-138, 205, 214-\>exit, 218-221, 258, 260, 262, 266, 284, 399-405, 451-454, 467-\>469, 473, 486, 488, 524-526, 545 |
| simpleflow/swf/mapper/querysets/\_\_init\_\_.py       |        4 |        0 |        0 |        0 |    100% |           |
| simpleflow/swf/mapper/querysets/activity.py           |       76 |        3 |       18 |        1 |     96% |63, 112-\>115, 233-234 |
| simpleflow/swf/mapper/querysets/base.py               |       15 |        1 |        0 |        0 |     93% |        14 |
| simpleflow/swf/mapper/querysets/domain.py             |       34 |        1 |        4 |        1 |     95% |        42 |
| simpleflow/swf/mapper/querysets/history.py            |       19 |       12 |        2 |        0 |     33% |16-17, 39-65 |
| simpleflow/swf/mapper/querysets/workflow.py           |      150 |       15 |       40 |       10 |     87% |51-52, 62, 73, 76, 136, 144-\>147, 152-\>155, 256-257, 339, 587-588, 602, 613, 687-689 |
| simpleflow/swf/mapper/responses/\_\_init\_\_.py       |        1 |        0 |        0 |        0 |    100% |           |
| simpleflow/swf/mapper/responses/\_base.py             |        5 |        0 |        2 |        0 |    100% |           |
| simpleflow/swf/mapper/settings.py                     |       36 |        5 |       10 |        3 |     83% |54-\>62, 80-81, 110, 134-136 |
| simpleflow/swf/mapper/utils.py                        |       80 |       14 |       24 |        4 |     83% |79, 81, 98-103, 106-111, 124, 126 |
| simpleflow/swf/process/\_\_init\_\_.py                |        2 |        0 |        0 |        0 |    100% |           |
| simpleflow/swf/process/decider/\_\_init\_\_.py        |        2 |        0 |        0 |        0 |    100% |           |
| simpleflow/swf/process/decider/base.py                |      102 |       69 |       18 |        0 |     28% |32-33, 81-104, 107, 110-112, 115-117, 129-133, 137, 153-158, 171, 185-187, 200-201, 215-240, 244-254, 258-264 |
| simpleflow/swf/process/decider/command.py             |        9 |        5 |        2 |        0 |     36% |     43-57 |
| simpleflow/swf/process/decider/helpers.py             |       24 |       14 |        6 |        0 |     33% |28-34, 58-79, 101-111 |
| simpleflow/swf/process/poller.py                      |       89 |       43 |        4 |        0 |     49% |31, 45, 55-61, 70-79, 86-96, 103-104, 119-123, 127, 131, 135, 143, 154-165, 170 |
| simpleflow/swf/process/worker/\_\_init\_\_.py         |        1 |        0 |        0 |        0 |    100% |           |
| simpleflow/swf/process/worker/base.py                 |      165 |       42 |       28 |        8 |     71% |35-36, 73, 79, 95-101, 112-114, 135-136, 160, 172-173, 191-194, 198-201, 215, 223-224, 231-232, 236, 259-\>exit, 263-274, 281-284, 288-292, 305-\>259 |
| simpleflow/swf/process/worker/command.py              |       15 |       10 |        4 |        0 |     26% |19-20, 49-67 |
| simpleflow/swf/process/worker/proxy.py                |      153 |       23 |       28 |        5 |     83% |60-61, 71, 101-104, 116-117, 163-\>165, 177, 187-196, 225-226, 230, 235-236 |
| simpleflow/swf/stats/\_\_init\_\_.py                  |        2 |        0 |        0 |        0 |    100% |           |
| simpleflow/swf/stats/base.py                          |       29 |        2 |        2 |        1 |     90% |     11-12 |
| simpleflow/swf/stats/pretty.py                        |      107 |       35 |       14 |        4 |     64% |35, 39, 48, 57-64, 68, 76, 152-189, 199, 205-219, 225-235, 241-283, 305, 322 |
| simpleflow/swf/task.py                                |      174 |       23 |       22 |        5 |     85% |26, 49, 88, 115-116, 142, 195, 217, 266-285, 304, 346-\>348, 370, 416-420 |
| simpleflow/swf/utils.py                               |       61 |       33 |       16 |        0 |     36% |20-38, 47-49, 74, 92-94, 100-104, 110-114, 118-121, 133-135 |
| simpleflow/task.py                                    |      259 |       41 |       46 |        9 |     80% |42, 60, 84-98, 113, 116, 134, 204-\>212, 279, 290-292, 307, 318, 361-\>363, 363-\>365, 365-\>exit, 373, 381, 385-389, 397, 401, 405, 408-409, 416-417, 427-430 |
| simpleflow/utils/\_\_init\_\_.py                      |       55 |        7 |       14 |        4 |     84% |32-33, 44, 56-57, 94, 101 |
| simpleflow/utils/\_dict.py                            |        7 |        0 |        4 |        0 |    100% |           |
| simpleflow/utils/\_json.py                            |       65 |       17 |       38 |        6 |     70% |20-\>22, 26-29, 31, 35, 40, 47-53, 83-84, 95 |
| simpleflow/utils/retry.py                             |       45 |        0 |       10 |        0 |    100% |           |
| simpleflow/workflow.py                                |       76 |       10 |        6 |        1 |     87% |72, 103-104, 143, 147, 150, 198, 219, 251, 254 |
| **TOTAL**                                             | **6868** | **1363** | **1636** |  **285** | **77%** |           |


## Setup coverage badge

Below are examples of the badges you can use in your main branch `README` file.

### Direct image

[![Coverage badge](https://raw.githubusercontent.com/botify-labs/simpleflow/python-coverage-comment-action-data/badge.svg)](https://htmlpreview.github.io/?https://github.com/botify-labs/simpleflow/blob/python-coverage-comment-action-data/htmlcov/index.html)

This is the one to use if your repository is private or if you don't want to customize anything.

### [Shields.io](https://shields.io) Json Endpoint

[![Coverage badge](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/botify-labs/simpleflow/python-coverage-comment-action-data/endpoint.json)](https://htmlpreview.github.io/?https://github.com/botify-labs/simpleflow/blob/python-coverage-comment-action-data/htmlcov/index.html)

Using this one will allow you to [customize](https://shields.io/endpoint) the look of your badge.
It won't work with private repositories. It won't be refreshed more than once per five minutes.

### [Shields.io](https://shields.io) Dynamic Badge

[![Coverage badge](https://img.shields.io/badge/dynamic/json?color=brightgreen&label=coverage&query=%24.message&url=https%3A%2F%2Fraw.githubusercontent.com%2Fbotify-labs%2Fsimpleflow%2Fpython-coverage-comment-action-data%2Fendpoint.json)](https://htmlpreview.github.io/?https://github.com/botify-labs/simpleflow/blob/python-coverage-comment-action-data/htmlcov/index.html)

This one will always be the same color. It won't work for private repos. I'm not even sure why we included it.

## What is that?

This branch is part of the
[python-coverage-comment-action](https://github.com/marketplace/actions/python-coverage-comment)
GitHub Action. All the files in this branch are automatically generated and may be
overwritten at any moment.