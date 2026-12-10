import pytest
from fastapi.testclient import TestClient

import main
from main import app
from sql_rules import RuleBasedSQLGenerator

COLUMNS = {
    "id": "int",
    "first_name": "varchar",
    "email": "varchar",
    "age": "int",
    "city": "varchar",
    "salary": "decimal",
    "department": "varchar",
    "created_at": "datetime",
    "address": "varchar",
}


@pytest.fixture
def gen():
    return RuleBasedSQLGenerator("employees", COLUMNS, "mysql")


@pytest.mark.parametrize(
    "question, expected",
    [
        ("show all employees", "SELECT * FROM `employees` LIMIT 100;"),
        (
            "show first name and email of employees where age > 30",
            "SELECT `first_name`, `email` FROM `employees` WHERE `age` > 30;",
        ),
        (
            "find employees with age greater than 30 and city is Delhi",
            "SELECT * FROM `employees` WHERE `age` > 30 AND `city` = 'Delhi';",
        ),
        (
            "how many employees where department is Sales",
            "SELECT COUNT(*) AS `count` FROM `employees` WHERE `department` = 'Sales';",
        ),
        (
            "average salary per department",
            "SELECT `department`, AVG(`salary`) AS `avg_salary` FROM `employees` GROUP BY `department`;",
        ),
        (
            "top 5 employees sorted by salary desc",
            "SELECT * FROM `employees` ORDER BY `salary` DESC LIMIT 5;",
        ),
        ("employee with highest salary", "SELECT * FROM `employees` ORDER BY `salary` DESC LIMIT 1;"),
        (
            "employees with salary between 1000 and 5000",
            "SELECT * FROM `employees` WHERE `salary` BETWEEN 1000 AND 5000;",
        ),
        (
            "update employees set salary to 5000 where id = 7",
            "UPDATE `employees` SET `salary` = 5000 WHERE `id` = 7;",
        ),
        (
            "add employee with first_name Rajat and age 28",
            "INSERT INTO `employees` (`first_name`, `age`) VALUES ('Rajat', 28);",
        ),
    ],
)
def test_rules(gen, question, expected):
    assert gen.generate(question)[0] == expected


def test_address_is_not_mistaken_for_add(gen):
    # The old generator matched "add" inside "address" and produced an INSERT.
    sql, _ = gen.generate("delete employees where address contains Main")
    assert sql == "DELETE FROM `employees` WHERE `address` LIKE '%Main%';"


def test_unscoped_delete_uses_placeholder(gen):
    sql, note = gen.generate("remove all employees")
    assert "<condition>" in sql
    assert "every row" in note


def test_values_are_escaped(gen):
    sql, _ = gen.generate("find employees where first name contains O'Brien")
    assert "'%O''Brien%'" in sql


def test_postgres_quoting_and_ilike():
    g = RuleBasedSQLGenerator("users", {"id": "integer", "name": "text"}, "postgresql", "public")
    sql, _ = g.generate("users where name starts with Al")
    assert sql == 'SELECT * FROM "public"."users" WHERE "name" ILIKE \'Al%\';'


@pytest.fixture
def client(monkeypatch):
    monkeypatch.setattr(main, "GEMINI_API_KEY", "")
    return TestClient(app)


def test_endpoint_rules(client):
    res = client.post(
        "/process-query",
        json={"natural_query": "show all employees", "table_name": "employees", "columns": COLUMNS},
    )
    assert res.status_code == 200
    body = res.json()
    assert body["source"] == "rules"
    assert body["sql_query"] == "SELECT * FROM `employees` LIMIT 100;"


def test_endpoint_validation(client):
    res = client.post(
        "/process-query", json={"natural_query": "  ", "table_name": "t", "columns": {"a": "int"}}
    )
    assert res.status_code == 422
    res = client.post("/process-query", json={"natural_query": "x", "table_name": "t", "columns": {}})
    assert res.status_code == 422


def test_ai_failure_falls_back_to_rules(client, monkeypatch):
    monkeypatch.setattr(main, "GEMINI_API_KEY", "fake-key")

    def boom(*args, **kwargs):
        raise OSError("network down")

    monkeypatch.setattr(main.urllib.request, "urlopen", boom)
    res = client.post(
        "/process-query",
        json={"natural_query": "show all employees", "table_name": "employees", "columns": COLUMNS},
    )
    assert res.status_code == 200
    assert res.json()["source"] == "rules"


def test_health(client):
    assert client.get("/health").json()["status"] == "ok"


def test_grouped_aggregate_ordering():
    g = RuleBasedSQLGenerator("employees", COLUMNS, "mysql")
    sql, _ = g.generate("average salary per department, highest first")
    assert sql == (
        "SELECT `department`, AVG(`salary`) AS `avg_salary` FROM `employees` "
        "GROUP BY `department` ORDER BY `avg_salary` DESC;"
    )
