import sys
from datetime import datetime

import pytest
import pytz

from apscheduler.jobstores.base import ConflictingIdError, JobLookupError
from apscheduler.jobstores.memory import MemoryJobStore
from apscheduler.util import localize


def dummy_job():
    pass


def dummy_job2():
    pass


def dummy_job3():
    pass


class DummyClass:
    def dummy_method(self, a, b):
        return a + b

    @classmethod
    def dummy_classmethod(cls, a, b):
        return a + b


dummy_instance = DummyClass()


@pytest.fixture
def memjobstore():
    yield MemoryJobStore()


@pytest.fixture
def sqlalchemyjobstore(tmpdir):
    db_path = tmpdir.join("apscheduler_unittest.sqlite")
    sqlalchemy = pytest.importorskip("apscheduler.jobstores.sqlalchemy")
    store = sqlalchemy.SQLAlchemyJobStore(url=f"sqlite:///{db_path}")
    store.start(None, "sqlalchemy")
    yield store
    store.shutdown()
    db_path.remove()


@pytest.fixture
def rethinkdbjobstore():
    rethinkdb = pytest.importorskip("apscheduler.jobstores.rethinkdb")
    store = rethinkdb.RethinkDBJobStore(database="apscheduler_unittest")
    store.start(None, "rethinkdb")
    yield store
    store.r.db_drop("apscheduler_unittest").run(store.conn)
    store.shutdown()


@pytest.fixture
def mongodbjobstore():
    mongodb = pytest.importorskip("apscheduler.jobstores.mongodb")
    store = mongodb.MongoDBJobStore(database="apscheduler_unittest")
    store.start(None, "mongodb")
    yield store
    store.client.drop_database(store.collection.database.name)
    store.shutdown()


@pytest.fixture
def redisjobstore():
    redis = pytest.importorskip("apscheduler.jobstores.redis")
    store = redis.RedisJobStore()
    store.start(None, "redis")
    yield store
    store.remove_all_jobs()
    store.shutdown()


@pytest.fixture
def zookeeperjobstore():
    zookeeper = pytest.importorskip("apscheduler.jobstores.zookeeper")
    store = zookeeper.ZooKeeperJobStore(path="/apscheduler_unittest")
    store.start(None, "zookeeper")
    yield store
    store.remove_all_jobs()
    store.shutdown()


@pytest.fixture
def etcdjobstore():
    etcd = pytest.importorskip("apscheduler.jobstores.etcd")
    store = etcd.EtcdJobStore(path="/apscheduler_unittest")
    store.start(None, "etcd")
    yield store
    store.remove_all_jobs()
    store.shutdown()


@pytest.fixture(
    params=[
        "memjobstore",
        "sqlalchemyjobstore",
        "mongodbjobstore",
        "redisjobstore",
        "rethinkdbjobstore",
        "zookeeperjobstore",
        "etcdjobstore",
    ],
    ids=["memory", "sqlalchemy", "mongodb", "redis", "rethinkdb", "zookeeper", "etcd"],
)
def jobstore(request):
    return request.getfixturevalue(request.param)


@pytest.fixture(
    params=[
        "sqlalchemyjobstore",
        "mongodbjobstore",
        "redisjobstore",
        "rethinkdbjobstore",
        "zookeeperjobstore",
        "etcdjobstore",
    ],
    ids=["sqlalchemy", "mongodb", "redis", "rethinkdb", "zookeeper", "etcd"],
)
def persistent_jobstore(request):
    return request.getfixturevalue(request.param)


@pytest.fixture
def create_add_job(timezone, create_job):
    def create(
        jobstore,
        func=dummy_job,
        run_date=datetime(2999, 1, 1),
        id=None,
        paused=False,
        **kwargs,
    ):
        run_date = localize(run_date, timezone)
        job = create_job(
            func=func,
            trigger="date",
            trigger_args={"run_date": run_date},
            id=id,
            **kwargs,
        )
        job.next_run_time = (
            None if paused else job.trigger.get_next_fire_time(None, run_date)
        )
        if jobstore:
            jobstore.add_job(job)
        return job

    return create


def test_add_callable_instance_method_job(jobstore, create_add_job):
    instance = DummyClass()
    initial_job = create_add_job(
        jobstore, instance.dummy_method, kwargs={"a": 1, "b": 2}
    )
    job = jobstore.lookup_job(initial_job.id)
    assert job.func(*job.args, **job.kwargs) == 3


def test_add_callable_class_method_job(jobstore, create_add_job):
    initial_job = create_add_job(
        jobstore, DummyClass.dummy_classmethod, kwargs={"a": 1, "b": 2}
    )
    job = jobstore.lookup_job(initial_job.id)
    assert job.func(*job.args, **job.kwargs) == 3


def test_add_textual_instance_method_job(jobstore, create_add_job):
    initial_job = create_add_job(
        jobstore,
        "tests.test_jobstores:dummy_instance.dummy_method",
        kwargs={"a": 1, "b": 2},
    )
    job = jobstore.lookup_job(initial_job.id)
    assert job.func(*job.args, **job.kwargs) == 3


def test_add_textual_class_method_job(jobstore, create_add_job):
    initial_job = create_add_job(
        jobstore,
        "tests.test_jobstores:DummyClass.dummy_classmethod",
        kwargs={"a": 1, "b": 2},
    )
    job = jobstore.lookup_job(initial_job.id)
    assert job.func(*job.args, **job.kwargs) == 3


def test_lookup_job(jobstore, create_add_job):
    initial_job = create_add_job(jobstore)
    job = jobstore.lookup_job(initial_job.id)
    assert job == initial_job


def test_lookup_nonexistent_job(jobstore):
    assert jobstore.lookup_job("foo") is None


def test_get_all_jobs(jobstore, create_add_job):
    job1 = create_add_job(jobstore, dummy_job, datetime(2016, 5, 3))
    job2 = create_add_job(jobstore, dummy_job2, datetime(2013, 8, 14))
    job3 = create_add_job(jobstore, dummy_job2, datetime(2013, 7, 11), paused=True)
    jobs = jobstore.get_all_jobs()
    assert jobs == [job2, job1, job3]


def test_get_pending_jobs(jobstore, create_add_job, timezone):
    create_add_job(jobstore, dummy_job, datetime(2016, 5, 3))
    job2 = create_add_job(jobstore, dummy_job2, datetime(2014, 2, 26))
    job3 = create_add_job(jobstore, dummy_job3, datetime(2013, 8, 14))
    create_add_job(jobstore, dummy_job3, datetime(2013, 7, 11), paused=True)
    jobs = jobstore.get_due_jobs(localize(datetime(2014, 2, 27), timezone))
    assert jobs == [job3, job2]

    jobs = jobstore.get_due_jobs(localize(datetime(2013, 8, 13), timezone))
    assert jobs == []


def test_get_pending_jobs_subsecond_difference(jobstore, create_add_job, timezone):
    job1 = create_add_job(jobstore, dummy_job, datetime(2014, 7, 7, 0, 0, 0, 401))
    job2 = create_add_job(jobstore, dummy_job2, datetime(2014, 7, 7, 0, 0, 0, 402))
    job3 = create_add_job(jobstore, dummy_job3, datetime(2014, 7, 7, 0, 0, 0, 400))
    jobs = jobstore.get_due_jobs(localize(datetime(2014, 7, 7, 1), timezone))
    assert jobs == [job3, job1, job2]


def test_get_next_run_time(jobstore, create_add_job, timezone):
    create_add_job(jobstore, dummy_job, datetime(2016, 5, 3))
    create_add_job(jobstore, dummy_job2, datetime(2014, 2, 26))
    create_add_job(jobstore, dummy_job3, datetime(2013, 8, 14))
    create_add_job(jobstore, dummy_job3, datetime(2013, 7, 11), paused=True)
    assert jobstore.get_next_run_time() == localize(datetime(2013, 8, 14), timezone)


def test_add_job_conflicting_id(jobstore, create_add_job):
    create_add_job(jobstore, dummy_job, datetime(2016, 5, 3), id="blah")
    pytest.raises(
        ConflictingIdError,
        create_add_job,
        jobstore,
        dummy_job2,
        datetime(2014, 2, 26),
        id="blah",
    )


def test_update_job(jobstore, create_add_job, timezone):
    job1 = create_add_job(jobstore, dummy_job, datetime(2016, 5, 3))
    job2 = create_add_job(jobstore, dummy_job2, datetime(2014, 2, 26))
    replacement = create_add_job(
        None, dummy_job, datetime(2016, 5, 4), id=job1.id, max_instances=6
    )
    assert replacement.max_instances == 6
    jobstore.update_job(replacement)

    jobs = jobstore.get_all_jobs()
    assert len(jobs) == 2
    assert jobs[0].id == job2.id
    assert jobs[1].id == job1.id
    assert jobs[1].next_run_time == localize(datetime(2016, 5, 4), timezone)
    assert jobs[1].max_instances == 6


@pytest.mark.parametrize(
    "next_run_time", [datetime(2013, 8, 13), None], ids=["earlier", "null"]
)
def test_update_job_next_runtime(jobstore, create_add_job, next_run_time, timezone):
    job1 = create_add_job(jobstore, dummy_job, datetime(2016, 5, 3))
    create_add_job(jobstore, dummy_job2, datetime(2014, 2, 26))
    job3 = create_add_job(jobstore, dummy_job3, datetime(2013, 8, 14))
    job1.next_run_time = localize(next_run_time, timezone) if next_run_time else None
    jobstore.update_job(job1)

    if next_run_time:
        assert jobstore.get_next_run_time() == job1.next_run_time
    else:
        assert jobstore.get_next_run_time() == job3.next_run_time


@pytest.mark.parametrize(
    "next_run_time", [datetime(2013, 8, 13), None], ids=["earlier", "null"]
)
@pytest.mark.parametrize("index", [0, 1, 2], ids=["first", "middle", "last"])
def test_update_job_clear_next_runtime(
    jobstore, create_add_job, next_run_time, timezone, index
):
    """
    Tests that update_job() maintains the proper ordering of the jobs,
    even when their next run times are initially the same.

    """
    jobs = [
        create_add_job(jobstore, dummy_job, datetime(2014, 2, 26), f"job{i}")
        for i in range(3)
    ]
    jobs[index].next_run_time = (
        localize(next_run_time, timezone) if next_run_time else None
    )
    jobstore.update_job(jobs[index])
    due_date = localize(datetime(2014, 2, 27), timezone)
    due_jobs = jobstore.get_due_jobs(due_date)

    assert len(due_jobs) == (3 if next_run_time else 2)
    due_job_ids = [job.id for job in due_jobs]
    if next_run_time:
        if index == 0:
            assert due_job_ids == ["job0", "job1", "job2"]
        elif index == 1:
            assert due_job_ids == ["job1", "job0", "job2"]
        else:
            assert due_job_ids == ["job2", "job0", "job1"]
    else:
        if index == 0:
            assert due_job_ids == ["job1", "job2"]
        elif index == 1:
            assert due_job_ids == ["job0", "job2"]
        else:
            assert due_job_ids == ["job0", "job1"]


def test_update_job_nonexistent_job(jobstore, create_add_job):
    job = create_add_job(None, dummy_job, datetime(2016, 5, 3))
    pytest.raises(JobLookupError, jobstore.update_job, job)


def test_one_job_fails_to_load(
    persistent_jobstore, create_add_job, monkeypatch, timezone
):
    job1 = create_add_job(persistent_jobstore, dummy_job, datetime(2016, 5, 3))
    job2 = create_add_job(persistent_jobstore, dummy_job2, datetime(2014, 2, 26))
    create_add_job(persistent_jobstore, dummy_job3, datetime(2013, 8, 14))

    # Make the dummy_job2 function disappear
    monkeypatch.delitem(globals(), "dummy_job3")

    jobs = persistent_jobstore.get_all_jobs()
    assert jobs == [job2, job1]

    assert persistent_jobstore.get_next_run_time() == localize(
        datetime(2014, 2, 26), timezone
    )


def test_remove_job(jobstore, create_add_job):
    job1 = create_add_job(jobstore, dummy_job, datetime(2016, 5, 3))
    job2 = create_add_job(jobstore, dummy_job2, datetime(2014, 2, 26))

    jobstore.remove_job(job1.id)
    jobs = jobstore.get_all_jobs()
    assert jobs == [job2]

    jobstore.remove_job(job2.id)
    jobs = jobstore.get_all_jobs()
    assert jobs == []


def test_remove_nonexistent_job(jobstore):
    pytest.raises(JobLookupError, jobstore.remove_job, "blah")


def test_remove_all_jobs(jobstore, create_add_job):
    create_add_job(jobstore, dummy_job, datetime(2016, 5, 3))
    create_add_job(jobstore, dummy_job2, datetime(2014, 2, 26))

    jobstore.remove_all_jobs()
    jobs = jobstore.get_all_jobs()
    assert jobs == []


def test_repr_memjobstore(memjobstore):
    assert repr(memjobstore) == "<MemoryJobStore>"


def test_repr_sqlalchemyjobstore(sqlalchemyjobstore):
    assert repr(sqlalchemyjobstore).startswith("<SQLAlchemyJobStore (url=")


def test_repr_mongodbjobstore(mongodbjobstore):
    assert repr(mongodbjobstore).startswith("<MongoDBJobStore (client=MongoClient(")


def test_repr_redisjobstore(redisjobstore):
    assert repr(redisjobstore) == "<RedisJobStore>"


def test_repr_zookeeperjobstore(zookeeperjobstore):
    class_sig = "<ZooKeeperJobStore (client=<kazoo.client.KazooClient"
    assert repr(zookeeperjobstore).startswith(class_sig)


def test_repr_etcdjobstore(etcdjobstore):
    class_sig = "<EtcdJobStore (client=<etcd3.client"
    assert repr(etcdjobstore).startswith(class_sig)


def test_memstore_close(memjobstore, create_add_job):
    create_add_job(memjobstore, dummy_job, datetime(2016, 5, 3))
    memjobstore.shutdown()
    assert not memjobstore.get_all_jobs()


def test_sqlalchemy_engine_ref():
    global sqla_engine
    sqlalchemy = pytest.importorskip("apscheduler.jobstores.sqlalchemy")
    sqla_engine = sqlalchemy.create_engine("sqlite:///")
    try:
        sqlalchemy.SQLAlchemyJobStore(engine=f"{__name__}:sqla_engine")
    finally:
        sqla_engine.dispose()
        del sqla_engine


def test_sqlalchemy_missing_engine():
    sqlalchemy = pytest.importorskip("apscheduler.jobstores.sqlalchemy")
    exc = pytest.raises(ValueError, sqlalchemy.SQLAlchemyJobStore)
    assert "Need either" in str(exc.value)


def test_mongodb_client_ref():
    global mongodb_client
    mongodb = pytest.importorskip("apscheduler.jobstores.mongodb")
    mongodb_client = mongodb.MongoClient()
    try:
        mongodb.MongoDBJobStore(client=f"{__name__}:mongodb_client")
    finally:
        mongodb_client.close()
        del mongodb_client


def test_zookeeper_client_ref():
    global zookeeper_client
    zookeeper = pytest.importorskip("apscheduler.jobstores.zookeeper")
    zookeeper_client = zookeeper.KazooClient()
    try:
        zookeeperjobstore = zookeeper.ZooKeeperJobStore(
            client=f"{__name__}:zookeeper_client"
        )
        zookeeperjobstore.start(None, "zookeeper")
        zookeeperjobstore.shutdown()
        assert zookeeper_client.connected is True
    finally:
        zookeeper_client.stop()
        zookeeper_client.close()
        del zookeeper_client


def test_zookeeper_client_keep_open():
    global zookeeper_client
    zookeeper = pytest.importorskip("apscheduler.jobstores.zookeeper")
    zookeeper_client = zookeeper.KazooClient()
    try:
        zookeeperjobstore = zookeeper.ZooKeeperJobStore(
            client=f"{__name__}:zookeeper_client", close_connection_on_exit=True
        )
        zookeeperjobstore.start(None, "zookeeper")
        zookeeperjobstore.shutdown()
        assert zookeeper_client.connected is False
    finally:
        del zookeeper_client


def test_mongodb_null_database():
    mongodb = pytest.importorskip("apscheduler.jobstores.mongodb")
    exc = pytest.raises(ValueError, mongodb.MongoDBJobStore, database="")
    assert '"database"' in str(exc.value)


def test_mongodb_null_collection():
    mongodb = pytest.importorskip("apscheduler.jobstores.mongodb")
    exc = pytest.raises(ValueError, mongodb.MongoDBJobStore, collection="")
    assert '"collection"' in str(exc.value)


def test_zookeeper_null_path():
    zookeeper = pytest.importorskip("apscheduler.jobstores.zookeeper")
    exc = pytest.raises(ValueError, zookeeper.ZooKeeperJobStore, path="")
    assert '"path"' in str(exc.value)


def test_etcd_null_path():
    etcd = pytest.importorskip("apscheduler.jobstores.etcd")
    exc = pytest.raises(ValueError, etcd.EtcdJobStore, path="")
    assert '"path"' in str(exc.value)


def test_etcd_client_ref():
    global etcd_client
    etcd = pytest.importorskip("apscheduler.jobstores.etcd")
    etcd_client = etcd.Etcd3Client()
    try:
        etcdjobstore = etcd.EtcdJobStore(client=f"{__name__}:etcd_client")
        etcdjobstore.start(None, "etcd")
        etcdjobstore.shutdown()
    finally:
        etcd_client.close()
        del etcd_client


@pytest.mark.parametrize(
    "tz",
    [
        pytest.param(pytz.timezone("Europe/Berlin"), id="zone"),
        pytest.param(pytz.utc, id="utc"),
        pytest.param(pytz.FixedOffset(240), id="offset"),
    ],
)
def test_restore_job_without_pytz(persistent_jobstore, create_job, monkeypatch, tz):
    """Test that jobs stored by APScheduler 3.10 or earlier don't need pytz."""
    run_date = tz.localize(datetime(2027, 6, 1, 9))
    job = create_job(
        func=dummy_job, trigger_args={"run_date": run_date}, next_run_time=run_date
    )
    persistent_jobstore.add_job(job)

    monkeypatch.setitem(sys.modules, "pytz", None)
    restored_job = persistent_jobstore.get_all_jobs()[0]

    assert restored_job.next_run_time.isoformat() == run_date.isoformat()
    assert restored_job.trigger.run_date.isoformat() == run_date.isoformat()
