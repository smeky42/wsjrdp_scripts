import datetime as _datetime

import pytest
from wsjrdp2027 import PeopleQuery, PeopleWhere


def _yaml_str_to_dict(yaml_str: str) -> dict:
    import io

    import yaml

    f = io.StringIO(yaml_str)

    return yaml.load(f, Loader=yaml.FullLoader)


class Test_PeopleWhere:
    def test_empty_where(self):
        where = PeopleWhere()
        assert where.status is None
        assert where.exclude_status is None
        assert where.contract_status is None
        assert where.exclude_contract_status is None


class Test_PeopleWhere_Yaml_To_Dict:
    @pytest.mark.parametrize(
        "yaml_str, expected_dict",
        [
            ("""status:""", {}),
            ("""status: false""", {"status": False}),
            ("""status: [false, 'registered']""", {"status": [False, "registered"]}),
        ],
    )
    def test_from_yaml(self, yaml_str, expected_dict):
        yaml_dict = _yaml_str_to_dict(yaml_str)
        where = PeopleWhere.from_dict(yaml_dict)
        where_dict = where.to_dict()
        assert where_dict == expected_dict


class Test_PeopleWhere__as_where_condition:
    @pytest.mark.parametrize(
        "raw_sql",
        [
            None,
            "id = 2",
            "complete_document_upload_at is NULL and status in ('upload', 'in_review', 'reviewed')",
        ],
    )
    def test_raw_sql(self, raw_sql: str | None):
        where_str = PeopleWhere(raw_sql=raw_sql).as_where_condition()
        assert where_str == (raw_sql or "")

    @pytest.mark.parametrize(
        "early_payer,expected",
        [
            (True, "people.early_payer = TRUE"),
            (False, "COALESCE(people.early_payer, FALSE) = FALSE"),
            (None, ""),
        ],
    )
    def test_early_payer(self, early_payer, expected):
        where = PeopleWhere(early_payer=early_payer)
        where_str = where.as_where_condition()
        assert where_str == expected

    @pytest.mark.parametrize(
        "foto_permission,expected",
        [
            (True, "people.foto_permission = TRUE"),
            (False, "COALESCE(people.foto_permission, FALSE) = FALSE"),
            (None, ""),
        ],
    )
    def test_foto_permission(self, foto_permission, expected):
        where = PeopleWhere(foto_permission=foto_permission)
        where_str = where.as_where_condition()
        assert where_str == expected

    @pytest.mark.parametrize(
        "jamboree_data_confirmed,expected",
        [
            (True, "people.jamboree_data_confirmed = TRUE"),
            (False, "COALESCE(people.jamboree_data_confirmed, FALSE) = FALSE"),
            (None, ""),
        ],
    )
    def test_jamboree_data_confirmed(self, jamboree_data_confirmed, expected):
        where = PeopleWhere(jamboree_data_confirmed=jamboree_data_confirmed)
        assert where.as_where_condition() == expected
        assert PeopleWhere.from_dict(where.to_dict()).as_where_condition() == expected

    @pytest.mark.parametrize(
        "wsjrdp_registration_number,expected",
        [
            (
                True,
                "NULLIF(btrim(people.wsj_registration_number::text), '') IS NOT NULL",
            ),
            (
                False,
                "NOT (NULLIF(btrim(people.wsj_registration_number::text), '') IS NOT NULL)",
            ),
            (None, ""),
        ],
    )
    def test_wsjrdp_registration_number(
        self, wsjrdp_registration_number, expected
    ):
        where = PeopleWhere(wsjrdp_registration_number=wsjrdp_registration_number)
        assert where.as_where_condition() == expected
        assert PeopleWhere.from_dict(where.to_dict()).as_where_condition() == expected

    def test_status(self):
        where_str = PeopleWhere(status="confirmed").as_where_condition()
        assert where_str == "people.status = 'confirmed'"

    def test_status_list(self):
        where_str = PeopleWhere(status=["registered", "confirmed"]).as_where_condition()
        assert where_str == "people.status IN ('registered', 'confirmed')"

    def test_status_comma_separated(self):
        where_str = PeopleWhere(status="registered,confirmed").as_where_condition()
        assert where_str == "people.status IN ('registered', 'confirmed')"

    def test_exclude_status(self):
        where_str = PeopleWhere(exclude_status="registered").as_where_condition()
        assert where_str == "people.status <> 'registered'"

    def test_contract_status(self):
        where_str = PeopleWhere(contract_status="confirmed").as_where_condition()
        assert where_str == "people.contract_status = 'confirmed'"

    def test_contract_status_list(self):
        where_str = PeopleWhere(contract_status="confirmed,ended").as_where_condition()
        assert where_str == "people.contract_status IN ('confirmed', 'ended')"

    def test_exclude_contract_status(self):
        where_str = PeopleWhere(exclude_contract_status="none").as_where_condition()
        assert where_str == "people.contract_status <> 'none'"

    def test_contract_status_beside_status(self):
        where_str = PeopleWhere(
            status="printed", contract_status="confirmed"
        ).as_where_condition()
        assert "people.status = 'printed'" in where_str
        assert "people.contract_status = 'confirmed'" in where_str

    def test_sepa_status(self):
        where_str = PeopleWhere(sepa_status="ok").as_where_condition()
        assert where_str == "COALESCE(people.sepa_status, 'ok') = 'ok'"

    def test_exclude_sepa_status(self):
        where_str = PeopleWhere(exclude_sepa_status="ok").as_where_condition()
        assert where_str == "COALESCE(people.sepa_status, 'ok') <> 'ok'"

    def test_installments_payment_method(self):
        where_str = PeopleWhere(
            installments_payment_method="direct_debit"
        ).as_where_condition()
        assert where_str == (
            "COALESCE(people.wsjrdp_installments_payment_method, 'direct_debit')"
            " = 'direct_debit'"
        )

    def test_exclude_installments_payment_method(self):
        where_str = PeopleWhere(
            exclude_installments_payment_method="credit_transfer"
        ).as_where_condition()
        assert where_str == (
            "COALESCE(people.wsjrdp_installments_payment_method, 'direct_debit')"
            " <> 'credit_transfer'"
        )

    def test_pre_notification_status(self):
        where_str = PeopleWhere(
            pre_notification_status="pre_notified"
        ).as_where_condition()
        assert where_str == (
            "EXISTS (SELECT pn.id FROM wsjrdp_direct_debit_pre_notifications pn "
            "WHERE pn.subject_type = 'Person' AND pn.subject_id = people.id "
            "AND pn.payment_status = 'pre_notified')"
        )

    def test_pre_notification_status_list(self):
        where_str = PeopleWhere(
            pre_notification_status=["pre_notified", "xml_generated"]
        ).as_where_condition()
        assert where_str == (
            "EXISTS (SELECT pn.id FROM wsjrdp_direct_debit_pre_notifications pn "
            "WHERE pn.subject_type = 'Person' AND pn.subject_id = people.id "
            "AND pn.payment_status IN ('pre_notified', 'xml_generated'))"
        )

    def test_exclude_pre_notification_status(self):
        where_str = PeopleWhere(
            exclude_pre_notification_status="pre_notified"
        ).as_where_condition()
        assert where_str == (
            "NOT EXISTS (SELECT pn.id FROM wsjrdp_direct_debit_pre_notifications pn "
            "WHERE pn.subject_type = 'Person' AND pn.subject_id = people.id "
            "AND pn.payment_status = 'pre_notified')"
        )

    def test_id(self):
        where_str = PeopleWhere(id=123).as_where_condition()
        assert where_str == "people.id = 123"

    def test_exclude_id(self):
        where_str = PeopleWhere(exclude_id=123).as_where_condition()
        assert where_str == "people.id <> 123"

    @pytest.mark.parametrize(
        "primary_group,expected",
        [
            (None, ""),
            ([], "FALSE"),
            (123, "people.primary_group_id = 123"),
            ([1, 2], "people.primary_group_id IN (1, 2)"),
            (
                "CMT",
                "people.primary_group_id IN (SELECT id FROM groups WHERE name = 'CMT' OR short_name = 'CMT' OR additional_info->>group_code = 'CMT')",
            ),
            (
                ["A1", "A2"],
                "people.primary_group_id IN (SELECT id FROM groups WHERE name IN ('A1', 'A2') OR short_name IN ('A1', 'A2') OR additional_info->>group_code IN ('A1', 'A2'))",
            ),
            (
                [1, "A1"],
                "people.primary_group_id IN (SELECT id FROM groups WHERE id = 1 OR name = 'A1' OR short_name = 'A1' OR additional_info->>group_code = 'A1')",
            ),
        ],
    )
    def test_primary_group(self, primary_group, expected):
        where_str = PeopleWhere(primary_group=primary_group).as_where_condition()
        assert where_str == expected

    def test_primary_group_id(self):
        where_str = PeopleWhere(primary_group_id=123).as_where_condition()
        assert where_str == "people.primary_group_id = 123"

    @pytest.mark.parametrize(
        "exclude_primary_group,expected",
        [
            (None, ""),
            ([], "TRUE"),
            (123, "people.primary_group_id <> 123"),
            ([1, 2], "people.primary_group_id NOT IN (1, 2)"),
            (
                "CMT",
                "people.primary_group_id NOT IN (SELECT id FROM groups WHERE name = 'CMT' OR short_name = 'CMT' OR additional_info->>group_code = 'CMT')",
            ),
            (
                ["A1", "A2"],
                "people.primary_group_id NOT IN (SELECT id FROM groups WHERE name IN ('A1', 'A2') OR short_name IN ('A1', 'A2') OR additional_info->>group_code IN ('A1', 'A2'))",
            ),
            (
                [1, "A1"],
                "people.primary_group_id NOT IN (SELECT id FROM groups WHERE id = 1 OR name = 'A1' OR short_name = 'A1' OR additional_info->>group_code = 'A1')",
            ),
        ],
    )
    def test_exclude_primary_group(self, exclude_primary_group, expected):
        where_str = PeopleWhere(
            exclude_primary_group=exclude_primary_group
        ).as_where_condition()
        assert where_str == expected

    def test_exclude_primary_group_id(self):
        where_str = PeopleWhere(exclude_primary_group_id=123).as_where_condition()
        assert where_str == "people.primary_group_id <> 123"

    def test_unit_code(self):
        where_str = PeopleWhere(unit_code="000000").as_where_condition()
        assert where_str == "people.unit_code = '000000'"

    def test_unit_code_is_null(self):
        where_str = PeopleWhere(unit_code=False).as_where_condition()
        assert where_str == "people.unit_code IS NULL"

    def test_unit_code_is_null_or_000000(self):
        where_str = PeopleWhere(unit_code=[False, "000000"]).as_where_condition()
        assert where_str == "(people.unit_code = '000000' OR people.unit_code IS NULL)"

    def test_exclude_unit_code(self):
        where_str = PeopleWhere(exclude_unit_code="000000").as_where_condition()
        assert where_str == "people.unit_code <> '000000'"

    @pytest.mark.parametrize(
        "note,expected",
        [
            (
                "foo",
                "'foo' = ANY(people.note_list)",
            ),
            (
                ["foo", "bar"],
                "('foo' = ANY(people.note_list) AND 'bar' = ANY(people.note_list))",
            ),
            (
                {"expr": "foo", "op": "like"},
                "EXISTS(WITH t AS (SELECT UNNEST(people.note_list) AS r) SELECT FROM t WHERE r LIKE 'foo')",
            ),
        ],
    )
    def test_note(self, note, expected):
        where_str = PeopleWhere(note=note).as_where_condition()
        assert where_str == expected

    @pytest.mark.parametrize(
        "exclude_note,expected",
        [
            (
                "foo",
                "'foo' <> ALL(people.note_list)",
            ),
            (
                ["foo", "bar"],
                "('foo' <> ALL(people.note_list) AND 'bar' <> ALL(people.note_list))",
            ),
            (
                {"expr": "foo", "op": "like"},
                "NOT EXISTS(WITH t AS (SELECT UNNEST(people.note_list) AS r) SELECT FROM t WHERE r LIKE 'foo')",
            ),
        ],
    )
    def test_exclude_note(self, exclude_note, expected):
        where = PeopleWhere(exclude_note=exclude_note)
        where_str = where.as_where_condition()
        assert where_str == expected

    @pytest.mark.parametrize(
        "arg,expected",
        [
            ("Region Nord", "'Region Nord' = ANY(people.tag_list)"),
            (["Region Nord"], "'Region Nord' = ANY(people.tag_list)"),
            (
                ["a", "b"],
                "('a' = ANY(people.tag_list) AND 'b' = ANY(people.tag_list))",
            ),
        ],
    )
    def test_tag(self, arg, expected):
        where_str = PeopleWhere(tag=arg).as_where_condition()
        assert where_str == expected

    @pytest.mark.parametrize(
        "arg,expected",
        [
            ("Region Nord", "'Region Nord' <> ALL(people.tag_list)"),
            (["Region Nord"], "'Region Nord' <> ALL(people.tag_list)"),
            (
                ["a", "b"],
                "('a' <> ALL(people.tag_list) AND 'b' <> ALL(people.tag_list))",
            ),
        ],
    )
    def test_exclude_tag(self, arg, expected):
        where_str = PeopleWhere(exclude_tag=arg).as_where_condition()
        assert where_str == expected


class Test_PeopleWhere__to_dict:
    @pytest.mark.parametrize(
        "raw_sql",
        [
            "id = 2",
            "complete_document_upload_at is NULL and status in ('upload', 'in_review', 'reviewed')",
        ],
    )
    def test_raw_sql(self, raw_sql: str | None):
        where = PeopleWhere(raw_sql=raw_sql)
        where_dict = where.to_dict()
        assert where_dict == {"raw_sql": raw_sql}

    def test_raw_sql__none(self):
        where = PeopleWhere(raw_sql=None)
        where_dict = where.to_dict()
        assert where_dict == {}

    def test_status(self):
        where_dict = PeopleWhere(status="confirmed").to_dict()
        assert where_dict == {"status": "confirmed"}

    def test_exclude_status(self):
        where_dict = PeopleWhere(exclude_status="registered").to_dict()
        assert where_dict == {"exclude_status": "registered"}

    def test_contract_status(self):
        where_dict = PeopleWhere(contract_status="confirmed").to_dict()
        assert where_dict == {"contract_status": "confirmed"}

    def test_exclude_contract_status(self):
        where_dict = PeopleWhere(exclude_contract_status=["none", "ended"]).to_dict()
        assert where_dict == {"exclude_contract_status": ["none", "ended"]}

    def test_contract_status_round_trip(self):
        where = PeopleWhere(contract_status="confirmed", exclude_status="deregistered")
        assert PeopleWhere.from_dict(where.to_dict()) == where

    def test_sepa_status(self):
        where_dict = PeopleWhere(sepa_status="ok").to_dict()
        assert where_dict == {"sepa_status": "ok"}

    def test_exclude_sepa_status(self):
        where_dict = PeopleWhere(exclude_sepa_status="ok").to_dict()
        assert where_dict == {"exclude_sepa_status": "ok"}

    def test_installments_payment_method_round_trip(self):
        where = PeopleWhere.from_dict(
            {
                "installments_payment_method": ["direct_debit"],
                "exclude_installments_payment_method": "credit_transfer",
            }
        )
        assert where.to_dict() == {
            "installments_payment_method": "direct_debit",
            "exclude_installments_payment_method": "credit_transfer",
        }
        assert PeopleWhere.from_dict(where.to_dict()) == where

    def test_pre_notification_status(self):
        where_dict = PeopleWhere(pre_notification_status="pre_notified").to_dict()
        assert where_dict == {"pre_notification_status": "pre_notified"}

    def test_exclude_pre_notification_status(self):
        where_dict = PeopleWhere(
            exclude_pre_notification_status="pre_notified"
        ).to_dict()
        assert where_dict == {"exclude_pre_notification_status": "pre_notified"}

    def test_pre_notification_status_roundtrip(self):
        where = PeopleWhere.from_dict({"pre_notification_status": ["pre_notified"]})
        assert where.pre_notification_status == ["pre_notified"]
        assert where.to_dict() == {"pre_notification_status": "pre_notified"}

    def test_id(self):
        where_dict = PeopleWhere(id=123).to_dict()
        assert where_dict == {"id": 123}

    def test_exclude_id(self):
        where_dict = PeopleWhere(exclude_id=123).to_dict()
        assert where_dict == {"exclude_id": 123}

    @pytest.mark.parametrize(
        "val,expected",
        [
            (None, {}),
            ([], {"primary_group": []}),
            (123, {"primary_group": 123}),
            ("123", {"primary_group": 123}),
            ("CMT", {"primary_group": "CMT"}),
            (["1", "A1"], {"primary_group": [1, "A1"]}),
            ([1, "A1"], {"primary_group": [1, "A1"]}),
        ],
    )
    def test_primary_group(self, val, expected):
        where_dict = PeopleWhere(primary_group=val).to_dict()
        assert where_dict == expected

    def test_primary_group_id(self):
        where_dict = PeopleWhere(primary_group_id=123).to_dict()
        assert where_dict == {"primary_group": 123}

    def test_exclude_primary_group_id(self):
        where_dict = PeopleWhere(exclude_primary_group_id=123).to_dict()
        assert where_dict == {"exclude_primary_group": 123}

    def test_unit_code(self):
        where_dict = PeopleWhere(unit_code="000000").to_dict()
        assert where_dict == {"unit_code": "000000"}

    def test_exclude_unit_code(self):
        where_dict = PeopleWhere(exclude_unit_code="000000").to_dict()
        assert where_dict == {"exclude_unit_code": "000000"}

    def test_tag(self):
        where_dict = PeopleWhere(tag="Region Nord").to_dict()
        assert where_dict == {"tag": "Region Nord"}

    def test_exclude_tag(self):
        where_dict = PeopleWhere(exclude_tag="Region Nord").to_dict()
        assert where_dict == {"exclude_tag": "Region Nord"}

    @staticmethod
    def __extract_op(obj, default: str) -> str:
        if isinstance(obj, dict):
            return obj.get("op", default)
        else:
            return default

    @pytest.mark.parametrize(
        "note,expected",
        [
            ("foo", "foo"),
            (["foo"], "foo"),
            ((x for x in ["foo"]), "foo"),
            ({"expr": "foo"}, "foo"),
            ({"expr": "foo", "func": "ANY", "op": "="}, "foo"),
            (
                {"expr": "foo", "func": "ANY", "op": "LIKE"},
                {"expr": "foo", "op": "LIKE"},
            ),
        ],
    )
    def test_note(self, note, expected):
        where = PeopleWhere(note=note)
        where_dict = where.to_dict()
        expected_where_dict = {"note": expected}
        assert where_dict == expected_where_dict
        assert where.note
        assert where.note.op == self.__extract_op(expected, "=")

    @pytest.mark.parametrize(
        "exclude_note,expected",
        [
            ("foo", "foo"),
            (["foo"], "foo"),
            ((x for x in ["foo"]), "foo"),
            ({"expr": "foo"}, "foo"),
            ({"expr": "foo", "func": "ANY", "op": "="}, "foo"),
            (
                {"expr": "foo", "func": "ANY", "op": "LIKE"},
                {"expr": "foo", "op": "NOT LIKE"},
            ),
        ],
    )
    def test_exclude_note(self, exclude_note, expected):
        where = PeopleWhere(exclude_note=exclude_note)
        where_dict = where.to_dict()
        expected_where_dict = {"exclude_note": expected}
        assert where_dict == expected_where_dict
        assert where.exclude_note
        assert where.exclude_note.op == self.__extract_op(expected, "<>")


@pytest.mark.time_machine(
    _datetime.datetime(2025, 8, 15, 12, 0, tzinfo=_datetime.UTC), tick=False
)
class Test_PeopleQuery:
    @pytest.mark.parametrize(
        "obj,expected_factory",
        [
            (None, lambda: PeopleQuery()),
            ({}, lambda: PeopleQuery()),
            (
                {"where": "people.id in (3, 4, 5)"},
                lambda: PeopleQuery(
                    where=PeopleWhere(raw_sql="people.id in (3, 4, 5)")
                ),
            ),
        ],
    )
    def test_normalize_ok(self, obj, expected_factory):
        expected = expected_factory()
        query = PeopleQuery.normalize(obj)
        assert query == expected

    @pytest.mark.parametrize(
        "obj,expected_exc,matching",
        [
            ({"xyz": None}, TypeError, "unexpected keyword argument 'xyz'"),
        ],
    )
    def test_normalize_fail(self, obj, expected_exc, matching):
        with pytest.raises(expected_exc, match=matching):
            PeopleQuery.normalize(obj)
