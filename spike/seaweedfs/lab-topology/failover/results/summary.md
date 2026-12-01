| setting | failure | run | leader changed at | new leader serves at | assign OK from | write OK from | slowest write | write statuses | read OK from | plain-PUT load OK from |
|---|---|---|---|---|---|---|---|---|---|---|
| base | data-kill leader | 1 | - | 0.2 | 0.0 | 5.7 | 3.0 | 200:437 503:15 | 0.0 | 6.0 |
| base | data-kill leader | 2 | - | 0.2 | 0.0 | 5.5 | 3.0 | 200:436 503:17 | 0.0 | 6.0 |
| base | data-kill leader | 3 | - | 0.1 | 0.0 | 5.8 | 3.0 | 200:436 503:17 | 0.0 | 6.0 |
| base | master-kill leader | 1 | 5.2 | 5.2 | 20.2 | 19.4 | 20.2 | 200:679 | 0.0 | 20.2 |
| base | master-kill leader | 2 | 3.8 | 3.9 | 18.8 | 17.9 | 19.0 | 200:678 | 0.0 | 18.8 |
| base | master-kill leader | 3 | 4.5 | 4.6 | 19.5 | 18.8 | 19.6 | 200:679 | 0.0 | 19.6 |
| base | pc-cut leader | 1 | 4.9 | 4.9 | 24.0 | 24.1 | 25.0 | 200:455 503:7 | 17.0 | 25.6 |
| base | pc-cut leader | 2 | 4.7 | 4.8 | 27.3 | 27.2 | 27.7 | 200:461 | 18.3 | 28.2 |
| base | pc-cut leader | 3 | 4.4 | 4.5 | 23.9 | 24.4 | 25.0 | 200:456 503:6 | 18.1 | 25.2 |
| base | pc-kill follower | 1 | - | 0.1 | 0.0 | 6.1 | 24.9 | 200:446 503:18 | 0.0 | 6.8 |
| base | pc-kill follower | 2 | - | 0.1 | 0.0 | 5.7 | 24.9 | 200:448 503:14 | 0.0 | 6.7 |
| base | pc-kill follower | 3 | - | 0.0 | 0.0 | 6.0 | 29.1 | 200:437 503:25 | 0.0 | 6.6 |
| base | pc-kill leader | 1 | 4.0 | 4.3 | 19.2 | 18.3 | 19.1 | 200:462 | 0.0 | 19.2 |
| base | pc-kill leader | 2 | 3.1 | 3.3 | 18.3 | 17.5 | 18.4 | 200:462 | 2.8 | 18.2 |
| base | pc-kill leader | 3 | 3.4 | 3.5 | 18.4 | 17.6 | 18.4 | 200:462 | 2.6 | 18.4 |
| et1000 | pc-cut leader | 1 | 1.5 | 1.6 | 27.6 | 27.9 | 29.7 | 200:460 | 20.2 | 30.3 |
| et1000 | pc-kill leader | 1 | 1.0 | 1.2 | 16.2 | 15.3 | 16.2 | 200:463 | 0.0 | 16.1 |
| et1000 | pc-kill leader | 2 | 1.4 | 1.6 | 16.6 | 15.8 | 16.5 | 200:464 | 3.4 | 16.5 |
| et1000 | pc-kill leader | 3 | 1.0 | 1.1 | 16.1 | 15.3 | 16.1 | 200:462 | 2.5 | 16.0 |
| et1500 | pc-cut leader | 1 | 2.8 | 3.0 | 23.6 | 24.6 | 25.1 | 200:456 503:7 | 0.0 | 25.3 |
| et1500 | pc-kill leader | 1 | 2.2 | 2.2 | 17.1 | 16.3 | 17.2 | 200:463 | 0.0 | 17.1 |
| et1500 | pc-kill leader | 2 | 1.9 | 2.1 | 16.9 | 16.3 | 17.1 | 200:462 | 3.4 | 17.0 |
| et1500 | pc-kill leader | 3 | 1.6 | 1.6 | 16.6 | 15.9 | 16.7 | 200:462 | 6.1 | 16.7 |

| setting | failure | runs | leader changed (min/med/max) | write hang (min/med/max) | slowest write (max) |
|---|---|---|---|---|---|
| base | data-kill leader | 3 | - | 5.5 / 5.7 / 5.8 | 3.0 |
| base | master-kill leader | 3 | 3.8 / 4.5 / 5.2 | 17.9 / 18.8 / 19.4 | 20.2 |
| base | pc-cut leader | 3 | 4.4 / 4.7 / 4.9 | 24.1 / 24.4 / 27.2 | 27.7 |
| base | pc-kill follower | 3 | - | 5.7 / 6.0 / 6.1 | 29.1 |
| base | pc-kill leader | 3 | 3.1 / 3.4 / 4.0 | 17.5 / 17.6 / 18.3 | 19.1 |
| et1000 | pc-cut leader | 1 | 1.5 / 1.5 / 1.5 | 27.9 / 27.9 / 27.9 | 29.7 |
| et1000 | pc-kill leader | 3 | 1.0 / 1.0 / 1.4 | 15.3 / 15.3 / 15.8 | 16.5 |
| et1500 | pc-cut leader | 1 | 2.8 / 2.8 / 2.8 | 24.6 / 24.6 / 24.6 | 25.1 |
| et1500 | pc-kill leader | 3 | 1.6 / 1.9 / 2.2 | 15.9 / 16.3 / 16.3 | 17.2 |

| setting | soak | seconds | leader changes | bad writes / writes | bad assigns / assigns |
|---|---|---|---|---|---|
| base | freeze-follower | 168 | 0 | 80 / 2439 | 34 / 2440 |
| base | freeze-leader | 168 | 2 | 603 / 2440 | 607 / 2440 |
| base | quiet | 246 | 0 | 0 / 3603 | 0 / 3602 |
| et1000 | freeze-follower | 168 | 0 | 86 / 2436 | 34 / 2439 |
| et1000 | freeze-leader | 168 | 5 | 1161 / 2438 | 1209 / 2437 |
| et1000 | quiet | 246 | 0 | 0 / 3602 | 0 / 3603 |
| et1500 | freeze-follower | 168 | 0 | 91 / 2437 | 34 / 2439 |
| et1500 | freeze-leader | 168 | 3 | 962 / 2439 | 980 / 2439 |
| et1500 | quiet | 246 | 0 | 0 / 3603 | 0 / 3603 |

| setting | frozen PC | freeze (s) | leader changed | write hang after it (s) |
|---|---|---|---|---|
| base | pc2 (follower) | 0.5 (actual 0.57) | no | 0.0 |
| base | pc2 (follower) | 1.0 (actual 1.10) | no | 0.0 |
| base | pc2 (follower) | 1.5 (actual 1.57) | no | 0.5 |
| base | pc2 (follower) | 2.0 (actual 2.06) | no | 1.1 |
| base | pc2 (follower) | 3.0 (actual 3.08) | no | 2.1 |
| base | pc2 (follower) | 4.0 (actual 4.05) | no | 3.1 |
| base | pc1 (leader) | 0.5 (actual 0.55) | no | 0.0 |
| base | pc1 (leader) | 1.0 (actual 1.08) | no | 0.0 |
| base | pc1 (leader) | 1.5 (actual 1.57) | no | 0.6 |
| base | pc1 (leader) | 2.0 (actual 2.09) | no | 1.1 |
| base | pc1 (leader) | 3.0 (actual 3.10) | YES | 22.4 |
| base | pc2 (leader) | 4.0 (actual 4.05) | YES | 17.1 |
| et1000 | pc2 (follower) | 0.5 (actual 0.55) | no | 0.0 |
| et1000 | pc2 (follower) | 1.0 (actual 1.06) | no | 0.2 |
| et1000 | pc2 (follower) | 1.5 (actual 1.56) | no | 0.6 |
| et1000 | pc2 (follower) | 2.0 (actual 2.06) | no | 1.2 |
| et1000 | pc2 (follower) | 3.0 (actual 3.05) | no | 2.1 |
| et1000 | pc2 (follower) | 4.0 (actual 4.06) | no | 3.1 |
| et1000 | pc1 (leader) | 0.5 (actual 0.55) | no | 0.0 |
| et1000 | pc1 (leader) | 1.0 (actual 1.05) | YES | 15.7 |
| et1000 | pc3 (leader) | 1.5 (actual 1.55) | YES | 15.3 |
| et1000 | pc1 (leader) | 2.0 (actual 2.05) | YES | 15.7 |
| et1000 | pc2 (leader) | 3.0 (actual 3.05) | YES | 15.6 |
| et1000 | pc1 (leader) | 4.0 (actual 4.06) | YES | 16.0 |
| et1500 | pc2 (follower) | 0.5 (actual 0.56) | no | 0.0 |
| et1500 | pc2 (follower) | 1.0 (actual 1.05) | no | 0.0 |
| et1500 | pc2 (follower) | 1.5 (actual 1.55) | no | 0.7 |
| et1500 | pc2 (follower) | 2.0 (actual 2.06) | no | 1.1 |
| et1500 | pc2 (follower) | 3.0 (actual 3.05) | no | 2.1 |
| et1500 | pc2 (follower) | 4.0 (actual 4.05) | no | 3.2 |
| et1500 | pc1 (leader) | 0.5 (actual 0.57) | no | 0.0 |
| et1500 | pc1 (leader) | 1.0 (actual 1.09) | no | 0.1 |
| et1500 | pc1 (leader) | 1.5 (actual 1.55) | no | 17.6 |
| et1500 | pc1 (leader) | 2.0 (actual 2.05) | YES | 15.6 |
| et1500 | pc2 (leader) | 3.0 (actual 3.05) | YES | 15.8 |
| et1500 | pc3 (leader) | 4.0 (actual 4.05) | YES | 16.3 |
