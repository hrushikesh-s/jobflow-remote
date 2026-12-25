def test_run_batch_jobs_parallel(tmp_path, monkeypatch) -> None:
    # a parallel process should not stop while another one is still running a job
    from pathlib import Path

    from jobflow_remote.jobs import batch
    from jobflow_remote.jobs.run import run_batch_jobs
    from jobflow_remote.remote.data import get_job_path
    from jobflow_remote.utils.data import suuid

    files_dir = tmp_path / "handle"
    dir_names = ("SUBMITTED_DIR", "RUNNING_DIR", "RUN_FINISHED_DIR", "LOCK_DIR")
    for dir_name in dir_names:
        (files_dir / getattr(batch, dir_name)).mkdir(parents=True)

    def write_job(script: str) -> str:
        job_id = suuid()
        job_path = Path(get_job_path(job_id, 1, tmp_path / "run"))
        job_path.mkdir(parents=True)
        (job_path / "submit.sh").write_text(script)
        return str(files_dir / batch.SUBMITTED_DIR / f"{job_id}_1")

    # each job looks for the file of the other one. The first one only finds it if
    # they run in parallel
    job_a, job_b = (
        write_job(f"cd {tmp_path}; touch {i}; sleep 2; ls {j} && touch {i}_parallel")
        for i, j in (("a", "b"), ("b", "a"))
    )
    # they are submitted by a job that takes longer than max_wait
    Path(write_job(f"sleep 3; touch {job_a} {job_b}")).touch()

    monkeypatch.chdir(tmp_path)
    run_batch_jobs(
        base_run_dir=tmp_path / "run",
        files_dir=files_dir,
        batch_uid=suuid(),
        max_wait=1,
        parallel_jobs=2,
        sleep_time=0.2,
    )

    assert (tmp_path / "a_parallel").exists()
    assert (tmp_path / "b_parallel").exists()
    assert len(list((files_dir / batch.RUN_FINISHED_DIR).iterdir())) == 3
