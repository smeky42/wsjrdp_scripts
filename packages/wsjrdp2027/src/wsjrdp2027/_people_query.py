from __future__ import annotations

import collections.abc as _collections_abc
import dataclasses as _dataclasses
import datetime as _datetime
import logging as _logging
import re as _re
import typing as _typing

from . import _types


if _typing.TYPE_CHECKING:
    from . import _role


_LOGGER = _logging.getLogger(__name__)


_StrOrIterable = str | _collections_abc.Iterable[str]
_StrOrNullIterable = (
    str
    | bool
    | _types.NullOrNotType
    | _collections_abc.Iterable[str | bool | _types.NullOrNotType]
)
_StrIntOrIterable = str | int | bool | _collections_abc.Iterable[str | int | bool]


class ArrayMatchDict(_typing.TypedDict, total=False):
    expr: str | _collections_abc.Iterable[str]
    op: str
    func: str


@_dataclasses.dataclass(kw_only=True)
class ArrayMatchExpr:
    expr: list[str]
    _op: str | None = None
    _func: str | None = None

    default_op: str = "="
    default_func: str = "ANY"

    def __init__(
        self,
        *,
        expr: str | _collections_abc.Iterable[str],
        op: str | None = None,
        func: str | None = None,
        default_op: str | None = None,
        default_func: str | None = None,
    ) -> None:
        if isinstance(expr, str):
            self.expr = [expr]
        else:
            self.expr = list(expr)
        if default_op:
            self.default_op = default_op.strip().upper()
        if default_func:
            self.default_func = default_func.strip().upper()
        if op:
            self._op = op.strip().upper()
        if func:
            self._func = func.strip().upper()

    @property
    def op(self) -> str:
        return self._op or self.default_op

    @property
    def func(self) -> str:
        return self._func or self.default_func

    @classmethod
    def normalize(
        cls,
        obj: _ArrayMatchLike,
        *,
        default_op: str = "=",
        default_func: str = "ANY",
        negate: bool = False,
    ) -> ArrayMatchExpr:
        maybe_negate = lambda e: e.negate() if negate else e
        if isinstance(obj, ArrayMatchExpr):
            return maybe_negate(obj)
        elif isinstance(obj, dict):
            d: dict[str, _typing.Any] = obj.copy()
            d.setdefault("op", default_op)
            d.setdefault("func", default_func)
            return maybe_negate(
                cls(**d, default_op=default_op, default_func=default_func)
            )
        elif isinstance(obj, str):
            return maybe_negate(
                cls(expr=obj, default_op=default_op, default_func=default_func)
            )
        else:
            return maybe_negate(
                cls(expr=list(obj), default_op=default_op, default_func=default_func)
            )

    @classmethod
    def normalize_or_none(
        cls,
        obj: _ArrayMatchLike | None,
        *,
        default_op: str = "=",
        default_func: str = "ANY",
        negate: bool = False,
    ) -> ArrayMatchExpr | None:
        if obj is None:
            return None
        else:
            return cls.normalize(
                obj, default_op=default_op, default_func=default_func, negate=negate
            )

    _FUNC_NEG = {
        None: None,
        "ANY": "ALL",
        "SOME": "ALL",
        "ALL": "ANY",
    }

    def negate(self) -> _typing.Self:
        import copy

        from . import _util

        negate_op = lambda op: _util.negate_sql_comparison_op(op)
        negate_func = lambda func: self._FUNC_NEG[func]

        return self.__class__(
            expr=copy.copy(self.expr),
            op=negate_op(self._op),
            func=negate_func(self._func),
            default_op=negate_op(self.default_op),
            default_func=negate_func(self.default_func),
        )

    def as_where_condition(self, *, array: str) -> str:
        from . import _util

        if not self.expr:
            return ""
        return _util.all_in_array_expr(
            array, *self.expr, op=self.op, join_op="AND", array_comp_func=self.func
        )

    def to_out(self) -> ArrayMatchDict | list[str] | str | None:
        if not self.expr:
            return None
        expr = self.expr[0] if len(self.expr) == 1 else self.expr[:]
        if self.op in (self.default_op, None) and self.func in (
            self.default_func,
            None,
        ):
            return expr
        else:
            d: ArrayMatchDict = {"expr": expr}
            if self.op and (self.op != self.default_op):
                d["op"] = self.op
            if self.func and (self.func != self.default_func):
                d["func"] = self.func
            return d


_ArrayMatchLike = ArrayMatchExpr | ArrayMatchDict | str | _collections_abc.Iterable[str]


@_dataclasses.dataclass(kw_only=True)
class PeopleWhere:
    exclude_deregistered: bool | None = None
    exclude_waiting_lists: bool | None = None
    role: tuple[_role.WsjRole, ...] | None = None
    email: _collections_abc.Sequence[str | _types.NullOrNotType] | None = None
    exclude_email: _collections_abc.Sequence[str | _types.NullOrNotType] | None = None
    status: _collections_abc.Sequence[str | _types.NullOrNotType] | None = None
    exclude_status: _collections_abc.Sequence[str | _types.NullOrNotType] | None = None
    # The participation contract (people.contract_status): none, confirmed,
    # replacement_pending or ended. Apart from status, which follows the
    # documents.
    contract_status: _collections_abc.Sequence[str | _types.NullOrNotType] | None = None
    exclude_contract_status: (
        _collections_abc.Sequence[str | _types.NullOrNotType] | None
    ) = None
    sepa_status: _collections_abc.Sequence[str | _types.NullOrNotType] | None = None
    exclude_sepa_status: (
        _collections_abc.Sequence[str | _types.NullOrNotType] | None
    ) = None
    pre_notification_status: (
        _collections_abc.Sequence[str | _types.NullOrNotType] | None
    ) = None
    exclude_pre_notification_status: (
        _collections_abc.Sequence[str | _types.NullOrNotType] | None
    ) = None
    installments_payment_method: (
        _collections_abc.Sequence[str | _types.NullOrNotType] | None
    ) = None
    exclude_installments_payment_method: (
        _collections_abc.Sequence[str | _types.NullOrNotType] | None
    ) = None
    id: _collections_abc.Sequence[int] | None = None
    exclude_id: _collections_abc.Sequence[int] | None = None
    primary_group: _collections_abc.Sequence[str | int] | None = None
    exclude_primary_group: _collections_abc.Sequence[str | int] | None = None
    early_payer: bool | None = None
    foto_permission: bool | None = None
    jamboree_data_confirmed: bool | None = None
    wsjrdp_registration_number: bool | None = None
    max_print_at: _datetime.date | None = None
    unit_code: _collections_abc.Sequence[str | _types.NullOrNotType] | None = None
    exclude_unit_code: _collections_abc.Sequence[str | _types.NullOrNotType] | None = (
        None
    )
    tag: ArrayMatchExpr | None = None
    exclude_tag: ArrayMatchExpr | None = None
    note: ArrayMatchExpr | None = None
    exclude_note: ArrayMatchExpr | None = None
    raw_sql: str | None = None
    not_: PeopleWhere | None = None
    or_: _collections_abc.Sequence[PeopleWhere] = ()
    and_: _collections_abc.Sequence[PeopleWhere] = ()

    def __init__(
        self,
        *,
        exclude_deregistered: bool | None = None,
        exclude_waiting_lists: bool | None = None,
        role: str
        | _role.WsjRole
        | _collections_abc.Iterable[str | _role.WsjRole]
        | None = None,
        email: _StrOrNullIterable | None = None,
        exclude_email: _StrOrNullIterable | None = None,
        status: _StrOrNullIterable | None = None,
        exclude_status: _StrOrNullIterable | None = None,
        contract_status: _StrOrNullIterable | None = None,
        exclude_contract_status: _StrOrNullIterable | None = None,
        sepa_status: _StrOrNullIterable | None = None,
        exclude_sepa_status: _StrOrNullIterable | None = None,
        pre_notification_status: _StrOrNullIterable | None = None,
        exclude_pre_notification_status: _StrOrNullIterable | None = None,
        installments_payment_method: _StrOrNullIterable | None = None,
        exclude_installments_payment_method: _StrOrNullIterable | None = None,
        id: _StrIntOrIterable | None = None,
        exclude_id: str | int | _collections_abc.Iterable[str | int] | None = None,
        primary_group_id: _StrIntOrIterable | None = None,
        exclude_primary_group_id: _StrIntOrIterable | None = None,
        primary_group: _StrIntOrIterable | None = None,
        exclude_primary_group: _StrIntOrIterable | None = None,
        early_payer: bool | None = None,
        foto_permission: bool | None = None,
        jamboree_data_confirmed: bool | None = None,
        wsjrdp_registration_number: bool | None = None,
        max_print_at: _datetime.date | str | None = None,
        unit_code: _StrOrNullIterable | None = None,
        exclude_unit_code: _StrOrNullIterable | None = None,
        tag: _ArrayMatchLike | None = None,
        exclude_tag: _ArrayMatchLike | None = None,
        note: _ArrayMatchLike | None = None,
        exclude_note: _ArrayMatchLike | None = None,
        raw_sql: str | None = None,
        not_: PeopleWhere | None = None,
        or_: _collections_abc.Iterable[PeopleWhere] | PeopleWhere | None = None,
        and_: _collections_abc.Iterable[PeopleWhere] | PeopleWhere | None = None,
    ) -> None:
        from . import _role, _util

        if not_ is not None:
            self.not_ = not_
        if or_ is not None:
            if isinstance(or_, PeopleWhere):
                or_ = [or_]
            self.or_ = tuple(or_)
        if and_ is not None:
            if isinstance(and_, PeopleWhere):
                and_ = [and_]
            self.and_ = tuple(and_)

        if exclude_deregistered is not None:
            self.exclude_deregistered = exclude_deregistered
        if exclude_waiting_lists is not None:
            self.exclude_waiting_lists = exclude_waiting_lists
        if role is not None:
            if isinstance(role, (str, _role.WsjRole)):
                self.role = (_role.WsjRole.from_any(role),)
            else:
                self.role = tuple(_role.WsjRole.from_any(r) for r in role)
        self.email = _to_str_or_null_list(email)
        self.exclude_email = _to_str_or_null_list(exclude_email)
        self.status = _to_str_or_null_list(status)
        self.exclude_status = _to_str_or_null_list(exclude_status)
        self.contract_status = _to_str_or_null_list(contract_status)
        self.exclude_contract_status = _to_str_or_null_list(exclude_contract_status)
        self.sepa_status = _to_str_or_null_list(sepa_status)
        self.exclude_sepa_status = _to_str_or_null_list(exclude_sepa_status)
        self.pre_notification_status = _to_str_or_null_list(pre_notification_status)
        self.exclude_pre_notification_status = _to_str_or_null_list(
            exclude_pre_notification_status
        )
        self.installments_payment_method = _to_str_or_null_list(
            installments_payment_method
        )
        self.exclude_installments_payment_method = _to_str_or_null_list(
            exclude_installments_payment_method
        )
        self.id = _util.to_int_list_or_none(id)
        self.exclude_id = _util.to_int_list_or_none(exclude_id)
        self.primary_group = _to_primary_group_list_or_none(
            primary_group, primary_group_id
        )
        self.exclude_primary_group = _to_primary_group_list_or_none(
            exclude_primary_group, exclude_primary_group_id
        )
        if early_payer is not None:
            self.early_payer = early_payer
        if foto_permission is not None:
            self.foto_permission = foto_permission
        if jamboree_data_confirmed is not None:
            self.jamboree_data_confirmed = jamboree_data_confirmed
        if wsjrdp_registration_number is not None:
            self.wsjrdp_registration_number = wsjrdp_registration_number
        if max_print_at is not None:
            self.max_print_at = _util.to_date(max_print_at)
        self.unit_code = _to_str_or_null_list(unit_code)
        self.exclude_unit_code = _to_str_or_null_list(exclude_unit_code)
        self.tag = ArrayMatchExpr.normalize_or_none(tag)
        self.exclude_tag = ArrayMatchExpr.normalize_or_none(exclude_tag, negate=True)
        self.note = ArrayMatchExpr.normalize_or_none(note)
        self.exclude_note = ArrayMatchExpr.normalize_or_none(exclude_note, negate=True)
        self.raw_sql = raw_sql or None

    @classmethod
    def normalize(cls, obj: _PeopleWhereLike, /) -> PeopleWhere:
        if isinstance(obj, PeopleWhere):
            return obj
        elif isinstance(obj, dict):
            return cls.from_dict(obj)
        else:
            return cls(raw_sql=str(obj))

    @classmethod
    def normalize_or_none(cls, obj: _PeopleWhereLike | None, /) -> PeopleWhere | None:
        if not obj:
            return None
        else:
            return cls.normalize(obj)

    @classmethod
    def from_dict(cls, d: dict | None, /) -> _typing.Self:
        d = d.copy() if d else {}
        if not_dict := d.pop("not", None):
            d["not_"] = cls.from_dict(not_dict)
        if and_list := d.pop("and", None):
            if isinstance(and_list, dict):
                d["and_"] = [cls.from_dict(and_list)]
            else:
                d["and_"] = [cls.from_dict(d) for d in and_list]
        if or_list := d.pop("or", None):
            if isinstance(or_list, dict):
                d["or_"] = [cls.from_dict(or_list)]
            else:
                d["or_"] = [cls.from_dict(d) for d in or_list]
        return cls(**d)

    @classmethod
    def from_keycloak_group(
        cls,
        groupname: str,
        *,
        exclude_deregistered: bool | None = None,
        exclude_waiting_lists: bool | None = None,
        status: _StrOrNullIterable | None = None,
    ) -> _typing.Self:
        from ._models import group as _group

        if exclude_deregistered is None:
            exclude_deregistered = True
        if exclude_waiting_lists is None:
            exclude_waiting_lists = True

        primary_group_id = None
        exclude_primary_group_id = None
        match groupname:
            case "BMT":
                role = "IST"
                primary_group_id = [45]
            case "IST":
                role = "IST"
                primary_group_id = _group.Group.IST_GROUPS
            case "CMT":
                role = "CMT"
                primary_group_id = [1]
            case "UL" | "CMT" | "YP":
                role = groupname
            case "EXT":
                role = None
                primary_group_id = _group.Group.EXT_GROUPS
            case _:
                raise RuntimeError(f"Unsupported {groupname=}")

        where = cls(
            role=role,
            exclude_deregistered=exclude_deregistered,
            exclude_waiting_lists=exclude_waiting_lists,
            primary_group_id=primary_group_id,
            exclude_primary_group_id=exclude_primary_group_id,
            status=status,
        )
        return where

    def to_dict(self) -> dict:
        def null_or_not_to_bool(x):
            if isinstance(x, _types.NullOrNotType):
                return x.bool_value
            else:
                return x

        def to_out(elts: _collections_abc.Sequence | ArrayMatchExpr | None, map=None):
            if elts is None:
                return None
            elif isinstance(elts, ArrayMatchExpr):
                return elts.to_out()
            elts = [null_or_not_to_bool(item) for item in elts]
            if map:
                elts = [map(item) for item in elts]
            if len(elts) == 1:
                return elts[0]
            else:
                return elts

        def iso_or_none(d: _datetime.date | _datetime.datetime | None) -> str | None:
            if d is not None:
                return d.isoformat()
            else:
                return None

        def recursive_to_dict(obj):
            if not obj:
                return None
            elif isinstance(obj, PeopleWhere):
                return obj.to_dict()
            elif isinstance(obj, (list, tuple)):
                if len(obj) == 1:
                    return obj[0].to_dict()
                else:
                    return [x.to_dict() for x in obj]
            else:
                raise RuntimeError

        regular_to_out_keys = [
            "email",
            "status",
            "contract_status",
            "sepa_status",
            "pre_notification_status",
            "installments_payment_method",
            "id",
            "primary_group",
            "unit_code",
            "tag",
            "note",
        ]
        exclude_to_out_keys = [f"exclude_{k}" for k in regular_to_out_keys]
        to_out_keys = regular_to_out_keys + exclude_to_out_keys

        d = {
            "exclude_deregistered": self.exclude_deregistered,
            "exclude_waiting_lists": self.exclude_waiting_lists,
            "role": to_out(self.role, map=str),
            "early_payer": self.early_payer,
            "foto_permission": self.foto_permission,
            "jamboree_data_confirmed": self.jamboree_data_confirmed,
            "wsjrdp_registration_number": self.wsjrdp_registration_number,
            "max_print_at": iso_or_none(self.max_print_at),
            "not": recursive_to_dict(self.not_),
            "or": recursive_to_dict(self.or_),
            "and": recursive_to_dict(self.and_),
            "raw_sql": self.raw_sql or None,
            **{k: to_out(getattr(self, k, None)) for k in to_out_keys},
        }
        return {k: v for k, v in d.items() if v is not None}

    __to_dict__ = to_dict

    def __repr__(self) -> str:
        """Represenation of this people where object.

        >>> PeopleWhere()
        PeopleWhere()
        >>> PeopleWhere(id=3)
        PeopleWhere(id=[3])
        """
        d = {
            key: val
            for fld in _dataclasses.fields(self)
            if (val := getattr(self, (key := fld.name), None)) is not None
        }
        for k in ["and_", "or_"]:
            if not d.get(k):
                d.pop(k, None)
        args = [f"{key}={val!r}" for key, val in d.items()]
        return f"{self.__class__.__qualname__}({', '.join(args)})"

    __str__ = __repr__

    def as_where_condition(self, *, people_table: str = "people") -> str:
        from ._models import group as _group
        from ._util import combine_where, in_expr, not_in_expr

        where = ""

        if self.exclude_deregistered:
            where = combine_where(
                where,
                f"{people_table}.status NOT IN ('deregistration_noted', 'deregistered')",
            )
        if self.exclude_waiting_lists:
            where = combine_where(
                where, not_in_expr("primary_group_id", _group.Group.WAITING_LIST_GROUPS)
            )
        if self.role is not None:
            payment_roles = []
            for role in self.role:
                payment_roles.extend(
                    [role.regular_payer_payment_role, role.early_payer_payment_role]
                )
            where = combine_where(
                where, in_expr(f"{people_table}.payment_role", payment_roles)
            )
        where = combine_where(
            where,
            self.__boolean_where(
                "early_payer", self.early_payer, people_table=people_table
            ),
            self.__boolean_where(
                "foto_permission", self.foto_permission, people_table=people_table
            ),
            self.__boolean_where(
                "jamboree_data_confirmed",
                self.jamboree_data_confirmed,
                people_table=people_table,
            ),
            self.__registration_number_where(people_table=people_table),
        )
        if self.max_print_at is not None:
            where = combine_where(
                where, f"{people_table}.print_at <= '{self.max_print_at.isoformat()}'"
            )

        where = combine_where(
            where,
            self.__primary_group_where(
                self.primary_group,
                people_table=people_table,
                exclude=False,
            ),
            self.__primary_group_where(
                self.exclude_primary_group,
                people_table=people_table,
                exclude=True,
            ),
        )
        where = combine_where(
            where,
            self.__pre_notification_where(
                self.pre_notification_status,
                people_table=people_table,
                exclude=False,
            ),
            self.__pre_notification_where(
                self.exclude_pre_notification_status,
                people_table=people_table,
                exclude=True,
            ),
        )

        for key in [
            "id",
            "sepa_status",
            "email",
            "status",
            "contract_status",
            "unit_code",
            "installments_payment_method",
        ]:
            expr = f"{people_table}.{key}"
            if key == "sepa_status":
                expr = f"COALESCE({expr}, 'ok')"
            elif key == "installments_payment_method":
                expr = f"COALESCE({people_table}.wsjrdp_installments_payment_method, 'direct_debit')"
            val = getattr(self, key, None)
            if val is not None:
                where = combine_where(where, in_expr(expr, val))
            exclude_key = f"exclude_{key}"
            exclude_val = getattr(self, exclude_key, None)
            if exclude_val is not None:
                where = combine_where(where, not_in_expr(expr, exclude_val))
        for key, col_name in [("tag", "tag_list"), ("note", "note_list")]:
            val: ArrayMatchExpr | None = getattr(self, key, None)
            if val is not None:
                where = combine_where(
                    where, val.as_where_condition(array=f"{people_table}.{col_name}")
                )
            exclude_key = f"exclude_{key}"
            exclude_val = getattr(self, exclude_key, None)
            if exclude_val is not None:
                where = combine_where(
                    where,
                    exclude_val.as_where_condition(array=f"{people_table}.{col_name}"),
                )
        if self.raw_sql is not None:
            where = combine_where(where, self.raw_sql)
        if self.not_ is not None:
            not_where = self.not_.as_where_condition(people_table=people_table)
            if not_where:
                where = combine_where(
                    where,
                    f"NOT ({not_where})",
                )
        if self.and_:
            and_where = combine_where(
                "",
                *(w.as_where_condition(people_table=people_table) for w in self.and_),
                op="AND",
            )
            if and_where:
                where = combine_where(where, f"({and_where})")
        if self.or_:
            or_where = combine_where(
                "",
                *(w.as_where_condition(people_table=people_table) for w in self.or_),
                op="OR",
            )
            if or_where:
                where = combine_where(where, f"({or_where})")

        return where

    def __boolean_where(
        self, key: str, val: bool | None, *, people_table: str = "people"
    ) -> str | None:
        expr = f"{people_table}.{key}"
        if (val := getattr(self, key, None)) is None:
            return None
        else:
            return f"{expr} = TRUE" if val else f"COALESCE({expr}, FALSE) = FALSE"

    def __registration_number_where(
        self, *, people_table: str = "people"
    ) -> str | None:
        val = self.wsjrdp_registration_number
        if val is None:
            return None
        expr = f"NULLIF(btrim({people_table}.wsj_registration_number::text), '') IS NOT NULL"
        return expr if val else f"NOT ({expr})"

    def __primary_group_where(
        self,
        val: _collections_abc.Sequence[str | int] | None,
        *,
        people_table: str = "people",
        exclude: bool = False,
    ) -> str | None:
        from ._util import combine_where, in_expr, not_in_expr

        in_not_in_expr = not_in_expr if exclude else in_expr
        expr = f"{people_table}.primary_group_id"

        if val is None:
            return None
        elif not val:
            return "TRUE" if exclude else "FALSE"
        elif all(isinstance(v, int) for v in val):
            return in_not_in_expr(expr, val)
        else:
            int_vals = []
            str_vals = []
            for v in val:
                if isinstance(v, int):
                    int_vals.append(v)
                else:
                    str_vals.append(v)

            group_where = combine_where(
                in_expr("id", int_vals, empty_expr=""),
                in_expr("name", str_vals),
                in_expr("short_name", str_vals),
                in_expr("additional_info->>group_code", str_vals),
                op="OR",
                sep=" ",
            )
            in_not_in = "NOT IN" if exclude else "IN"
            return f"{expr} {in_not_in} (SELECT id FROM groups WHERE {group_where})"

    def __pre_notification_where(
        self,
        val: _collections_abc.Sequence[str | _types.NullOrNotType] | None,
        *,
        people_table: str = "people",
        exclude: bool = False,
    ) -> str | None:
        """(NOT) EXISTS a ``wsjrdp_direct_debit_pre_notifications`` row for the
        person whose ``payment_status`` matches *val*."""
        from ._util import in_expr

        if not val:
            return None
        status_cond = in_expr("pn.payment_status", val)
        not_str = "NOT " if exclude else ""
        return (
            f"{not_str}EXISTS ("
            f"SELECT pn.id FROM wsjrdp_direct_debit_pre_notifications pn "
            f"WHERE pn.subject_type = 'Person' "
            f"AND pn.subject_id = {people_table}.id "
            f"AND {status_cond})"
        )


_PeopleWhereLike = PeopleWhere | dict | str


class PeopleQueryDict(_typing.TypedDict, total=False):
    where: PeopleWhere | None
    email_only_where: PeopleWhere | None
    limit: int | None
    offset: int | None
    now: _datetime.datetime | None
    collection_date: _datetime.date | None
    include_sepa_mail_in_mailing_to: bool | None
    use_sepa_mailing: bool | None


@_dataclasses.dataclass(kw_only=True)
class PeopleQuery:
    """Selects people and how they are mailed.

    With `use_sepa_mailing` a batch mails by the `sepa_mailing_*` columns instead of
    `mailing_*`.
    """

    where: PeopleWhere | None = None
    email_only_where: PeopleWhere | None = None
    limit: int | None = None
    offset: int | None = None
    now: _datetime.datetime
    collection_date: _datetime.date | None = None
    include_sepa_mail_in_mailing_to: bool | None = None
    use_sepa_mailing: bool | None = None

    def __init__(
        self,
        *,
        where: PeopleWhere | dict | str | None = None,
        email_only_where: PeopleWhere | dict | None = None,
        limit: int | None = None,
        offset: int | None = None,
        now: _datetime.datetime | _datetime.date | str | float | None = None,
        collection_date: _datetime.date | str | None = None,
        include_sepa_mail_in_mailing_to: bool | None = None,
        use_sepa_mailing: bool | None = None,
    ) -> None:
        from . import _util

        if use_sepa_mailing and include_sepa_mail_in_mailing_to:
            raise ValueError(
                "Only one of use_sepa_mailing and include_sepa_mail_in_mailing_to"
                " must be set"
            )

        self.where = PeopleWhere.normalize_or_none(where)
        self.email_only_where = PeopleWhere.normalize_or_none(email_only_where)
        self.limit = int(limit) if (isinstance(limit, (int, float)) or limit) else None
        self.offset = (
            int(offset) if (isinstance(offset, (int, float)) or offset) else None
        )
        self.now = _util.to_datetime(now)
        self.collection_date = _util.to_date_or_none(collection_date)
        self.include_sepa_mail_in_mailing_to = include_sepa_mail_in_mailing_to
        self.use_sepa_mailing = use_sepa_mailing

    @classmethod
    def from_dict(cls, d: PeopleQueryDict | None, /) -> _typing.Self:
        return cls(**(d or {}))

    @classmethod
    def normalize(cls, obj: _PeopleQueryLike | None, /) -> PeopleQuery:
        if obj is None:
            return cls()
        if isinstance(obj, PeopleQuery):
            return obj
        elif isinstance(obj, dict):
            return cls.from_dict(obj)  # type: ignore
        else:
            raise TypeError(f"Unsupported argument type: {type(obj).__qualname__!r}")

    @property
    def today(self) -> _datetime.date:
        return self.now.date()

    def __to_dict__(self) -> dict[str, _typing.Any]:
        def _map(k, v):
            if isinstance(v, PeopleWhere):
                return v.__to_dict__()
            else:
                return v

        field_names = [f.name for f in _dataclasses.fields(self)]
        d = {
            k: _map(k, v)
            for k in field_names
            if (v := getattr(self, k, None)) is not None
        }
        return d

    def replace(self, **kwargs: _typing.Unpack[PeopleQueryDict]) -> _typing.Self:
        for f in _dataclasses.fields(self):
            key = f.name
            val = getattr(self, key)
            if key not in kwargs:
                kwargs[key] = val  # ty: ignore
        return self.__class__(**kwargs)

    def get_where_condition(self) -> str:
        if self.where:
            return self.where.as_where_condition()
        else:
            return "TRUE"


_PeopleQueryLike = PeopleQuery | dict


_T = _typing.TypeVar("_T")
_R = _typing.TypeVar("_R")


def _to_list(
    arg: _StrOrNullIterable | None = None,
    /,
    map: _collections_abc.Callable[[_T], _R] = str,  # type: ignore
) -> list[_R]:
    if arg is None:
        return []
    if isinstance(arg, str):
        return [map(_typing.cast(_T, x.strip())) for x in arg.split(",")]
    elif isinstance(arg, _collections_abc.Iterable):
        return [map(_typing.cast(_T, x)) for x in arg]
    else:
        return [map(_typing.cast(_T, arg))]


def _to_str_or_null_type(x: _typing.Any) -> str | _types.NullOrNotType:
    if x is None:
        return _types.NULL
    elif isinstance(x, bool):
        return _types.NOT_NULL if x else _types.NULL
    else:
        return str(x)


def _to_str_or_null_list(
    arg: _StrOrNullIterable | None = None, /
) -> list[str | _types.NullOrNotType] | None:
    return _to_list(arg, map=_to_str_or_null_type) or None


def _normalize_group_name_or_id(x: int | str | None) -> int | str | None:
    if x is None:
        return None
    elif isinstance(x, int):
        return x
    else:
        s = x.strip()
        if not s:
            return None
        elif _re.fullmatch("[0-9]+", s):
            return int(s, base=10)
        else:
            return s


def _to_primary_group_list_or_none(*args) -> list[str | int] | None:
    from . import _util

    if all(arg is None for arg in args):
        return None
    return [
        x
        for x in map(_normalize_group_name_or_id, _util.iter_nested_int_or_str(*args))
        if x is not None
    ]
