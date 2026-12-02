# 📝 Reflection - Deliverable 4: Data Quality Checks, Tests and CI

## 🎯 What I Did

- Wrote `src/checks.py` with 13 data quality checks. Each one counts bad rows, so 0 is PASS. A WARN check reports a known problem, and a FAIL check stops the run with an error
- Ran the checks on the real data. The first run gave 12 PASS, 1 WARN (the newest silver day was 4 days late) and 0 FAIL
- Saved 3 real API responses in `tests/sample` and wrote 9 pytest tests that use them and never call the API. 5 of the tests feed a check bad data to prove it can fail
- Added pytest to the Docker image. The 9 tests passed in 29.49 seconds
- Wrote `.github/workflows/ci.yml` so GitHub runs the tests on every push
- Wrote `run_pipeline.ps1`, which runs the 5 stages in order and stops at the first one that fails
- Ran the whole pipeline on the current data. Silver went from 6237 to 6309 rows, and all 13 checks passed
- Moved `data/` aside and ran the pipeline on nothing. It built 216 bronze rows, 6309 silver rows and gold tables of 9, 730, 6309 and 216 rows, with 13 PASS
- Drew the architecture diagram in the README and shortened the older results

## 💡 What I Learned

- ✅ A check that can never fail proves nothing, so I tested each check with data that was built to be bad
- ✅ WARN is for known problems in the data, and FAIL is for a broken rule. Only FAIL stops the pipeline
- ✅ Tests on saved samples run fast, and they give the same answer every time because they never use the internet
- ✅ GitHub Actions runs the same tests on a clean machine, so it shows whether the code works anywhere, not only on my computer
- ✅ A fresh run from an empty folder is the best proof. 701 days times 9 cities is 6309, and the pipeline gave exactly 6309
- ✅ Always check a number by arithmetic. I expected about 290 new silver rows, but only 72 arrived (8 new days times 9 cities), because the November days were already in silver

## 🧗 Challenges I Faced

- The Docker build took 60 seconds, and most of it was unpacking the image, not installing pytest
- Some pasted outputs were missing the file sizes, so I asked for a second check instead of guessing
- My output filter did not hide the Spark messages, so I saved the output to a log file and searched that
- Not tested yet: a day when the UTC date and the South African date are different. `ingest_bronze.py` uses UTC and `ingest_recent.py` uses South African time, so a gap between history and recent days is possible

## 🛠️ Tools Used

`Python` · `PySpark` · `Delta Lake` · `pytest` · `GitHub Actions` · `Docker` · `PowerShell` · `Mermaid` · `Git`

---

*Deliverable 4 of the South African Weather Pipeline project*
