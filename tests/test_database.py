import pytest
from unittest.mock import Mock
from kettu.exceptions import HTTPError
from sqlmodel import Field, Session, SQLModel, select
from sqlmodel.main import default_registry
from webtest.app import TestRequest as EnvironBuilder
from wolf.app import Application
from wolf.app.response import Response
from wolf.app.services.post import Mailman, PostOffice
from wolf_sql import SQLDatabase
from sqlalchemy.orm import registry
from sqlalchemy.exc import OperationalError


other_registry = registry()


class Hero(SQLModel, table=True):
    id: int | None = Field(default=None, primary_key=True)
    name: str
    secret_name: str
    age: int | None = None


class Citizen(SQLModel, table=True, registry=other_registry):
    id: int | None = Field(default=None, primary_key=True)
    name: str
    age: int | None = None


def test_empty_database_init():
    db = SQLDatabase(url="sqlite://", registries=())
    assert len(db) == 0
    assert db.initialize() is db


def test_database_init():
    db = SQLDatabase(url="sqlite://")
    assert Hero._sa_registry in db
    assert len(db) == 1
    assert tuple(db) == (default_registry,)


def test_database_init_other_registries():
    db = SQLDatabase(url="sqlite://", registries=(other_registry,))
    assert Hero._sa_registry not in db
    assert len(db) == 1
    assert tuple(db) == (other_registry,)


def test_context_manager_success():
    hero_1 = Hero(name="Deadpond", secret_name="Dive Wilson")
    hero_2 = Hero(name="Spider-Boy", secret_name="Pedro Parqueador")
    hero_3 = Hero(name="Rusty-Man", secret_name="Tommy Sharp", age=48)

    db = SQLDatabase("sqlite://")
    db.initialize()
    with db.sqlsession() as session:
        session.add(hero_1)
        session.add(hero_2)
        session.add(hero_3)

    with db.sqlsession() as session:
        statement = select(Hero).where(Hero.name == "Spider-Boy")
        hero = session.exec(statement).first()
        assert hero.secret_name == "Pedro Parqueador"

    Hero.metadata.drop_all(bind=db.engine)


def test_context_manager_failure():
    hero = Hero(name="Deadpond", secret_name="Dive Wilson")

    db = SQLDatabase("sqlite://")
    db.initialize()

    with pytest.raises(NotImplementedError):
        with db.sqlsession() as session:
            session.add(hero)
            raise NotImplementedError('This is bad omen.')

    with db.sqlsession() as session:
        statement = select(Hero).where(Hero.name == "Deadpond")
        hero = session.exec(statement).first()
        assert hero is None


def test_context_manager_wrong_registry():
    hero = Hero(name="Deadpond", secret_name="Dive Wilson")

    db = SQLDatabase("sqlite://", registries=(other_registry,))
    db.initialize()

    with pytest.raises(OperationalError):
        with db.sqlsession() as session:
            session.add(hero)

    other_registry.metadata.drop_all(bind=db.engine)


@pytest.mark.parametrize("result, status, saved", [
    (None, "200 OK", 1),
    (RuntimeError("A mistake."), "500 Internal Server Error", 0),
    (HTTPError(400), "400 Bad Request", 0),
    # This is an answer: what the view did before is saved.
    (Response(400), "400 Bad Request", 1),
])
def test_request(tmp_path, result, status, saved):
    def view(request):
        request.get(Session).add(
            Hero(name="Deadpond", secret_name="Dive Wilson"))
        if isinstance(result, Exception):
            raise result
        return result or Response(200)

    app = Application(resolver=Mock(resolve=view))
    db = SQLDatabase(f"sqlite:///{tmp_path / 'database.db'}")
    app.use(db)
    db.initialize(app)

    start_response = Mock()
    app(EnvironBuilder.blank("/").environ, start_response)
    assert start_response.call_args.args[0] == status
    with db.sqlsession() as session:
        assert len(session.exec(select(Hero)).all()) == saved


def test_request_commit_failure(tmp_path):
    """The client is told when what it sent could not be saved."""
    def view(request):
        # The same primary key, twice.
        request.get(Session).add_all([
            Hero(id=1, name="Deadpond", secret_name="Dive Wilson"),
            Hero(id=1, name="Spider-Boy", secret_name="Pedro Parqueador"),
        ])
        return Response(200)

    app = Application(resolver=Mock(resolve=view))
    db = SQLDatabase(f"sqlite:///{tmp_path / 'database.db'}")
    app.use(db)
    db.initialize()

    start_response = Mock()
    app(EnvironBuilder.blank("/").environ, start_response)
    assert start_response.call_args.args[0] == "500 Internal Server Error"
    with db.sqlsession() as session:
        assert session.exec(select(Hero)).all() == []


@pytest.mark.parametrize("services", [(Session, Mailman), (Mailman, Session)])
@pytest.mark.parametrize("ids, status, sent", [
    ((1, 2), "200 OK", 1),
    ((1, 1), "500 Internal Server Error", 0),
])
def test_mails_are_sent_after_the_commit(
        tmp_path, services, ids, status, sent):
    """Whatever the order in which the view requests the services."""
    def view(request):
        for service in services:
            request.get(service)
        request.get(Session).add_all([
            Hero(id=id, name="Deadpond", secret_name="Dive Wilson")
            for id in ids
        ])
        request.get(Mailman).post(
            origin="test@test.com",
            targets=["toto@test.com"],
            subject="Welcome",
            text="Your heroes are saved."
        )
        return Response(200)

    app = Application(resolver=Mock(resolve=view))
    db = SQLDatabase(f"sqlite:///{tmp_path / 'database.db'}")
    office = PostOffice(tmp_path / "mail")
    app.use(db, office)
    db.initialize()

    start_response = Mock()
    app(EnvironBuilder.blank("/").environ, start_response)
    assert start_response.call_args.args[0] == status
    assert len(office.mailbox) == sent
