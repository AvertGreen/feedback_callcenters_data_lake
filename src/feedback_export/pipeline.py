"""
Пайплайн выгрузки Feedback Call Centers из Hive data lake (PySpark / Cubespark).

Запуск: продовый Apache Zeppelin (%pyspark) или Cubespark.
Локально — только разработка (без доступа к БД).
"""

from __future__ import annotations

from datetime import datetime
from typing import Dict, Iterable, List, Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


SCHEMA = "resultsmanagement"
PART_CURRENT = "9999-12"

TABLES = [
    "feedback_Tickets",
    "feedback_CallCenters",
    "feedback_ContactTitles",
    "feedback_CorrectActionStatuses",
    "feedback_CorrectActionTypes",
    "feedback_Doctors",
    "feedback_Employees",
    "feedback_Origins",
    "feedback_ProblemSources",
    "feedback_SpecialMarks",
    "feedback_Statuses",
    "feedback_Subjects",
    "feedback_Subtopics",
    "feedback_TicketDecisions",
    "feedback_TicketProblemSources",
    "feedback_TicketRepeatReasons",
    "feedback_TicketResponseTypes",
    "feedback_TicketsContactOffices",
    "feedback_TicketsEmployees",
    "feedback_TicketSpecialMarks",
    "feedback_TicketsProducts",
    "feedback_TicketSubtopics",
]

EXPORT_COLUMNS = [
    "Номер обращения",
    "Первичное обращение",
    "Причина повторного обращения",
    "Канал поступления обращения",
    "Тема",
    "Офис Инициатор",
    "Агломерация Офис Инициатор",
    "Тип собственности Офис Инициатор",
    "Площадка КЦ",
    "Дата регистрации",
    "Категория отзыва",
    "Подкатегория отзыва",
    "Код подразделения по BOI",
    "Офис, на который поступило обращение",
    "Агломерация Офис, на который поступило обращение",
    "Тип собственности Офис, на который поступило обращение",
    "Куратор МО",
    "Ответственный сотрудник",
    "Ответственный",
    "Врач",
    "Обращение",
    "Артикул продукта",
    "Ответ пациенту, дата",
    "Заключение",
    "Дата закрытия отзыва",
    "Общий срок с момента получения до момента закрытия",
    "Сотрудник, на которого оставлен отзыв",
    "Суть обращения",
    "Итоги расследования",
    "Выводы",
    "Причины возврата (за чей счет)",
    "Баллы МО",
    "Баллы СОТР",
    "Удовлетворенность пациента",
    "Статус обращения",
    "Способ ответа",
    "Contact ID",
    "Пациент - ФИО",
    "Дата рождения",
    "Пол",
    "Контактный телефон",
    "Email",
    "Ответить в срок до",
    "Дата инцидента",
    "ФИО контактного лица",
    "ИНЗ",
    "Дата ИНЗ",
    "ИНЗ 2",
    "Дата ИНЗ 2",
    "Связанное обращение",
    "Стандартное обращение",
    "Обоснованность",
    "Решение по обращению",
    "Источник проблемы",
    "Приоритет",
    "Тип обращения",
    "Дополнительная информация",
    "Возврат (сумма, руб.)",
    "Бонусы (сумма)",
    "Номер дисконтной карты",
    "Дата поступления",
    "Бесплатная пересдача",
    "Срок действия (бонусы)",
    "Бонусы вместо возврата (сумма)",
    "Возврат доп. расходов (сумма, руб.)",
    "Размер дисконтной карты",
    "Купон",
    "Номинал купона (руб.)",
    "Госпитализация",
    "Риск здоровья ребенка",
    "Угроза обращения в гос. органы",
]


def get_spark(app_name: str = "feedback_callcenters_export") -> SparkSession:
    return SparkSession.builder.appName(app_name).enableHiveSupport().getOrCreate()


def fqtn(table: str, schema: str = SCHEMA) -> str:
    return f"`{schema}`.`{table}`"


def partition_predicate(part_cur: str = PART_CURRENT, extra: Optional[Iterable[str]] = None) -> str:
    parts = [part_cur] + list(extra or [])
    return " OR ".join(f"part_end_month = '{p}'" for p in parts)


def read_table(
    spark: SparkSession,
    table: str,
    schema: str = SCHEMA,
    part_cur: str = PART_CURRENT,
    extra_parts: Optional[Iterable[str]] = None,
) -> DataFrame:
    pred = partition_predicate(part_cur, extra_parts)
    return spark.sql(f"SELECT * FROM {fqtn(table, schema)} WHERE {pred}")


def describe_tables(
    spark: SparkSession,
    tables: Optional[List[str]] = None,
    schema: str = SCHEMA,
) -> Dict[str, DataFrame]:
    result = {}
    for table in tables or TABLES:
        result[table] = spark.sql(f"DESCRIBE {fqtn(table, schema)}")
    return result


def print_schemas(spark: SparkSession, tables: Optional[List[str]] = None) -> None:
    for table, df in describe_tables(spark, tables).items():
        print("=" * 80)
        print(table)
        df.show(200, truncate=False)


def _first_existing(df: DataFrame, candidates: List[str]) -> Optional[str]:
    cols = {c.lower(): c for c in df.columns}
    for name in candidates:
        if name.lower() in cols:
            return cols[name.lower()]
    return None


def _null(alias: str):
    return F.lit(None).cast("string").alias(alias)


def _pick(df_alias: str, col: Optional[str], alias: str):
    if col is None:
        return _null(alias)
    return F.col(f"{df_alias}.{col}").alias(alias)


def _date(df_alias: str, col: Optional[str], alias: str):
    if col is None:
        return _null(alias)
    return F.date_format(F.col(f"{df_alias}.{col}"), "dd.MM.yyyy").alias(alias)


def _dim(df: DataFrame, alias: str, id_candidates: List[str], name_candidates: List[str]) -> DataFrame:
    id_c = _first_existing(df, id_candidates)
    name_c = _first_existing(df, name_candidates)
    if id_c is None:
        return df.sparkSession.createDataFrame([], "id string, name string").alias(alias)
    name_expr = F.col(name_c).alias("name") if name_c else F.lit(None).cast("string").alias("name")
    return df.select(F.col(id_c).alias("id"), name_expr).alias(alias)


def build_export(
    spark: SparkSession,
    date_from: str,
    date_to: str,
    part_cur: str = PART_CURRENT,
    extra_parts: Optional[Iterable[str]] = None,
) -> DataFrame:
    """
    Собирает витрину выгрузки.

    Эвристический поиск имён колонок (PascalCase / snake_case).
    После Discovery зафиксируйте точные имена в config/column_mapping.yaml.
    """
    tickets = read_table(spark, "feedback_Tickets", part_cur=part_cur, extra_parts=extra_parts)
    subjects = read_table(spark, "feedback_Subjects", part_cur=part_cur, extra_parts=extra_parts)
    statuses = read_table(spark, "feedback_Statuses", part_cur=part_cur, extra_parts=extra_parts)
    origins = read_table(spark, "feedback_Origins", part_cur=part_cur, extra_parts=extra_parts)
    call_centers = read_table(spark, "feedback_CallCenters", part_cur=part_cur, extra_parts=extra_parts)
    doctors = read_table(spark, "feedback_Doctors", part_cur=part_cur, extra_parts=extra_parts)
    employees = read_table(spark, "feedback_Employees", part_cur=part_cur, extra_parts=extra_parts)
    decisions = read_table(spark, "feedback_TicketDecisions", part_cur=part_cur, extra_parts=extra_parts)
    response_types = read_table(spark, "feedback_TicketResponseTypes", part_cur=part_cur, extra_parts=extra_parts)
    action_types = read_table(spark, "feedback_CorrectActionTypes", part_cur=part_cur, extra_parts=extra_parts)
    repeat_reasons = read_table(spark, "feedback_TicketRepeatReasons", part_cur=part_cur, extra_parts=extra_parts)
    problem_sources = read_table(spark, "feedback_ProblemSources", part_cur=part_cur, extra_parts=extra_parts)
    ticket_ps = read_table(spark, "feedback_TicketProblemSources", part_cur=part_cur, extra_parts=extra_parts)
    offices = read_table(spark, "feedback_TicketsContactOffices", part_cur=part_cur, extra_parts=extra_parts)
    ticket_emps = read_table(spark, "feedback_TicketsEmployees", part_cur=part_cur, extra_parts=extra_parts)
    products = read_table(spark, "feedback_TicketsProducts", part_cur=part_cur, extra_parts=extra_parts)
    ticket_subtopics = read_table(spark, "feedback_TicketSubtopics", part_cur=part_cur, extra_parts=extra_parts)
    subtopics = read_table(spark, "feedback_Subtopics", part_cur=part_cur, extra_parts=extra_parts)

    t_id = _first_existing(tickets, ["Id", "id", "TicketId"])
    reg_col = _first_existing(tickets, ["RegistrationDate", "registration_date", "CreatedAt", "CreateDate"])
    if t_id is None or reg_col is None:
        raise ValueError(
            "В feedback_Tickets не найдены Id / RegistrationDate. "
            "Запустите print_schemas() и поправьте кандидатов в pipeline.py."
        )

    tickets_f = tickets.filter(
        (F.to_date(F.col(reg_col)) >= F.to_date(F.lit(date_from)))
        & (F.to_date(F.col(reg_col)) <= F.to_date(F.lit(date_to)))
    ).alias("t")

    subj = _dim(subjects, "subj", ["Id", "id"], ["Name", "name", "Title"])
    st = _dim(statuses, "st", ["Id", "id"], ["Name", "name", "Title"])
    orig = _dim(origins, "orig", ["Id", "id"], ["Name", "name", "Title"])
    cc = _dim(call_centers, "cc", ["Id", "id"], ["Name", "name", "Code", "Title"])
    doc = _dim(doctors, "doc", ["Id", "id"], ["FullName", "Name", "Fio", "FIO"])
    emp = _dim(employees, "emp", ["Id", "id"], ["FullName", "Name", "Fio", "FIO"])
    dec = _dim(decisions, "dec", ["Id", "id"], ["Name", "name", "Title"])
    rt = _dim(response_types, "rt", ["Id", "id"], ["Name", "name", "Title"])
    at = _dim(action_types, "at", ["Id", "id"], ["Name", "name", "Title"])
    emp_lookup = emp.select(F.col("id").alias("emp_id"), F.col("name").alias("emp_name"))

    # --- aggregates ---
    rr_ticket = _first_existing(repeat_reasons, ["TicketId", "ticket_id"])
    rr_name = _first_existing(repeat_reasons, ["Name", "name", "Reason", "Title"])
    if rr_ticket and rr_name:
        rr = (
            repeat_reasons.groupBy(rr_ticket)
            .agg(F.concat_ws(", ", F.collect_set(F.col(rr_name))).alias("repeat_reason"))
            .withColumnRenamed(rr_ticket, "ticket_id")
            .alias("rr")
        )
    else:
        rr = spark.createDataFrame([], "ticket_id string, repeat_reason string").alias("rr")

    tps_ticket = _first_existing(ticket_ps, ["TicketId", "ticket_id"])
    tps_ps = _first_existing(ticket_ps, ["ProblemSourceId", "problem_source_id"])
    ps_id = _first_existing(problem_sources, ["Id", "id"])
    ps_name = _first_existing(problem_sources, ["Name", "name", "Title"])
    if tps_ticket and tps_ps and ps_id and ps_name:
        psa = (
            ticket_ps.alias("tps")
            .join(problem_sources.alias("ps"), F.col(f"tps.{tps_ps}") == F.col(f"ps.{ps_id}"), "left")
            .groupBy(F.col(f"tps.{tps_ticket}").alias("ticket_id"))
            .agg(F.concat_ws(", ", F.collect_set(F.col(f"ps.{ps_name}"))).alias("problem_sources"))
            .alias("psa")
        )
    else:
        psa = spark.createDataFrame([], "ticket_id string, problem_sources string").alias("psa")

    ts_ticket = _first_existing(ticket_subtopics, ["TicketId", "ticket_id"])
    ts_sub = _first_existing(ticket_subtopics, ["SubtopicId", "subtopic_id"])
    sub_id = _first_existing(subtopics, ["Id", "id"])
    sub_name = _first_existing(subtopics, ["Name", "name", "Title"])
    if ts_ticket and ts_sub and sub_id and sub_name:
        sa = (
            ticket_subtopics.alias("ts")
            .join(subtopics.alias("sub"), F.col(f"ts.{ts_sub}") == F.col(f"sub.{sub_id}"), "left")
            .groupBy(F.col(f"ts.{ts_ticket}").alias("ticket_id"))
            .agg(F.concat_ws(", ", F.collect_set(F.col(f"sub.{sub_name}"))).alias("subtopics"))
            .alias("sa")
        )
    else:
        sa = spark.createDataFrame([], "ticket_id string, subtopics string").alias("sa")

    pr_ticket = _first_existing(products, ["TicketId", "ticket_id"])
    pr_article = _first_existing(products, ["Article", "article", "ProductCode", "Sku", "Code"])
    if pr_ticket and pr_article:
        pr = (
            products.groupBy(pr_ticket)
            .agg(F.concat_ws(", ", F.collect_set(F.col(pr_article).cast("string"))).alias("articles"))
            .withColumnRenamed(pr_ticket, "ticket_id")
            .alias("pr")
        )
    else:
        pr = spark.createDataFrame([], "ticket_id string, articles string").alias("pr")

    # --- offices ---
    of_ticket = _first_existing(offices, ["TicketId", "ticket_id"])
    of_name = _first_existing(offices, ["OfficeName", "office_name", "Name", "Office"])
    of_agglo = _first_existing(offices, ["Agglomeration", "agglomeration", "Region"])
    of_own = _first_existing(offices, ["OwnershipType", "ownership_type", "PropertyType"])
    of_boi = _first_existing(offices, ["BoiCode", "boi_code", "DivisionCode"])
    of_init = _first_existing(offices, ["IsInitiator", "is_initiator", "Initiator"])
    of_target = _first_existing(offices, ["IsTarget", "is_target", "IsRecipient", "Target"])

    def office_df(flag_col: Optional[str], alias: str) -> DataFrame:
        empty = spark.createDataFrame(
            [],
            "ticket_id string, office_name string, agglomeration string, ownership_type string, boi_code string",
        ).alias(alias)
        if not of_ticket:
            return empty
        cols = [
            F.col(of_ticket).alias("ticket_id"),
            F.col(of_name).alias("office_name") if of_name else F.lit(None).cast("string").alias("office_name"),
            F.col(of_agglo).alias("agglomeration") if of_agglo else F.lit(None).cast("string").alias("agglomeration"),
            F.col(of_own).alias("ownership_type") if of_own else F.lit(None).cast("string").alias("ownership_type"),
            F.col(of_boi).alias("boi_code") if of_boi else F.lit(None).cast("string").alias("boi_code"),
        ]
        src = offices
        if flag_col:
            src = offices.filter(
                (F.col(flag_col) == True)  # noqa: E712
                | (F.col(flag_col) == 1)
                | (F.lower(F.col(flag_col).cast("string")) == "true")
            )
        return src.select(*cols).dropDuplicates(["ticket_id"]).alias(alias)

    if of_init or of_target:
        oi = office_df(of_init, "oi")
        ot = office_df(of_target or of_init, "ot")
    else:
        oi = office_df(None, "oi")
        ot = office_df(None, "ot")

    # --- employees by role ---
    te_ticket = _first_existing(ticket_emps, ["TicketId", "ticket_id"])
    te_emp = _first_existing(ticket_emps, ["EmployeeId", "employee_id"])
    te_role = _first_existing(ticket_emps, ["RoleName", "role_name", "Role", "EmployeeRole"])

    def emp_by_role(pattern: str, alias: str) -> DataFrame:
        empty = spark.createDataFrame([], "ticket_id string, employee_id string").alias(alias)
        if not (te_ticket and te_emp and te_role):
            return empty
        return (
            ticket_emps.filter(F.lower(F.col(te_role)).rlike(pattern))
            .select(F.col(te_ticket).alias("ticket_id"), F.col(te_emp).alias("employee_id"))
            .dropDuplicates(["ticket_id"])
            .alias(alias)
        )

    te_cur = emp_by_role("куратор", "te_cur")
    te_resp = emp_by_role("ответственн.*сотруд", "te_resp")
    te_rev = emp_by_role("отзыв", "te_rev")

    # --- FK on tickets ---
    subject_fk = _first_existing(tickets, ["SubjectId", "subject_id"])
    status_fk = _first_existing(tickets, ["StatusId", "status_id"])
    origin_fk = _first_existing(tickets, ["OriginId", "origin_id"])
    cc_fk = _first_existing(tickets, ["CallCenterId", "call_center_id"])
    doctor_fk = _first_existing(tickets, ["DoctorId", "doctor_id"])
    decision_fk = _first_existing(tickets, ["DecisionId", "decision_id", "TicketDecisionId"])
    response_fk = _first_existing(tickets, ["ResponseTypeId", "response_type_id"])
    action_fk = _first_existing(tickets, ["ActionTypeId", "action_type_id", "CorrectActionTypeId", "TypeId"])
    resp_emp_fk = _first_existing(tickets, ["ResponsibleEmployeeId", "responsible_employee_id", "OwnerId"])
    parent_fk = _first_existing(tickets, ["ParentTicketId", "parent_ticket_id", "PrimaryTicketId"])

    number_col = _first_existing(tickets, ["Number", "number", "TicketNumber"])
    close_col = _first_existing(tickets, ["CloseDate", "close_date", "ClosedAt"])
    body_col = _first_existing(tickets, ["Body", "body", "AppealText", "Text", "Description"])
    essence_col = _first_existing(tickets, ["Essence", "essence", "ClaimEssence", "Summary"])
    conclusion_col = _first_existing(tickets, ["Conclusion", "conclusion"])
    inv_col = _first_existing(tickets, ["InvestigationResults", "investigation_results", "Investigation"])
    findings_col = _first_existing(tickets, ["Findings", "findings", "Conclusions"])
    return_col = _first_existing(tickets, ["ReturnReason", "return_reason"])
    mo_pts = _first_existing(tickets, ["MoPoints", "mo_points", "MOPoints"])
    emp_pts = _first_existing(tickets, ["EmployeePoints", "employee_points", "SotrPoints"])
    sat_col = _first_existing(tickets, ["PatientSatisfaction", "patient_satisfaction", "Satisfaction"])
    contact_id = _first_existing(tickets, ["ContactId", "contact_id"])
    patient_fio = _first_existing(tickets, ["PatientFullName", "patient_full_name", "PatientFio", "PatientName"])
    birth_col = _first_existing(tickets, ["PatientBirthDate", "patient_birth_date", "BirthDate"])
    gender_col = _first_existing(tickets, ["PatientGender", "patient_gender", "Gender", "Sex"])
    phone_col = _first_existing(tickets, ["PatientPhone", "patient_phone", "Phone", "ContactPhone"])
    email_col = _first_existing(tickets, ["PatientEmail", "patient_email", "Email"])
    deadline_col = _first_existing(tickets, ["ResponseDeadline", "response_deadline", "AnswerUntil"])
    incident_col = _first_existing(tickets, ["IncidentDate", "incident_date"])
    contact_person = _first_existing(tickets, ["ContactPersonFullName", "contact_person_full_name", "ContactPerson"])
    inz_col = _first_existing(tickets, ["Inz", "inz", "INZ", "Inz1"])
    inz_date = _first_existing(tickets, ["InzDate", "inz_date", "INZDate"])
    inz2_col = _first_existing(tickets, ["Inz2", "inz2", "INZ2"])
    inz2_date = _first_existing(tickets, ["Inz2Date", "inz2_date"])
    related_col = _first_existing(tickets, ["RelatedTicketNumber", "related_ticket_number", "RelatedTicket"])
    standard_col = _first_existing(tickets, ["IsStandard", "is_standard", "StandardAppeal"])
    validity_col = _first_existing(tickets, ["Validity", "validity", "Justification", "IsJustified"])
    priority_col = _first_existing(tickets, ["Priority", "priority"])
    addinfo_col = _first_existing(tickets, ["AdditionalInfo", "additional_info", "ExtraInfo"])
    refund_col = _first_existing(tickets, ["RefundAmount", "refund_amount", "ReturnAmount"])
    bonus_col = _first_existing(tickets, ["BonusAmount", "bonus_amount"])
    card_col = _first_existing(tickets, ["DiscountCardNumber", "discount_card_number"])
    received_col = _first_existing(tickets, ["ReceivedDate", "received_date", "IncomingDate"])
    retake_col = _first_existing(tickets, ["FreeRetake", "free_retake"])
    bonus_until = _first_existing(tickets, ["BonusValidUntil", "bonus_valid_until"])
    bonus_instead = _first_existing(tickets, ["BonusInsteadOfRefund", "bonus_instead_of_refund"])
    extra_ref = _first_existing(tickets, ["ExtraExpensesRefund", "extra_expenses_refund"])
    card_size = _first_existing(tickets, ["DiscountCardSize", "discount_card_size"])
    coupon_col = _first_existing(tickets, ["Coupon", "coupon"])
    coupon_nom = _first_existing(tickets, ["CouponNominal", "coupon_nominal"])
    hosp_col = _first_existing(tickets, ["Hospitalization", "hospitalization"])
    child_risk = _first_existing(tickets, ["ChildHealthRisk", "child_health_risk"])
    gov_threat = _first_existing(tickets, ["GovAppealThreat", "gov_appeal_threat"])
    resp_date = _first_existing(tickets, ["PatientResponseDate", "patient_response_date", "AnswerDate"])

    def jfk(left: DataFrame, right: DataFrame, fk: Optional[str], right_alias_id: str = "id") -> DataFrame:
        if fk is None:
            return left.join(right, F.lit(1) == F.lit(0), "left")
        return left.join(right, F.col(f"t.{fk}") == F.col(right_alias_id), "left")

    joined = tickets_f
    joined = jfk(joined, subj, subject_fk, "subj.id")
    joined = jfk(joined, st, status_fk, "st.id")
    joined = jfk(joined, orig, origin_fk, "orig.id")
    joined = jfk(joined, cc, cc_fk, "cc.id")
    joined = jfk(joined, doc, doctor_fk, "doc.id")
    joined = jfk(joined, dec, decision_fk, "dec.id")
    joined = jfk(joined, rt, response_fk, "rt.id")
    joined = jfk(joined, at, action_fk, "at.id")

    emp_own = emp_lookup.alias("emp_own")
    if resp_emp_fk:
        joined = joined.join(emp_own, F.col(f"t.{resp_emp_fk}") == F.col("emp_own.emp_id"), "left")
    else:
        joined = joined.join(emp_own, F.lit(1) == F.lit(0), "left")

    joined = (
        joined.join(rr, F.col(f"t.{t_id}") == F.col("rr.ticket_id"), "left")
        .join(oi, F.col(f"t.{t_id}") == F.col("oi.ticket_id"), "left")
        .join(ot, F.col(f"t.{t_id}") == F.col("ot.ticket_id"), "left")
        .join(te_cur, F.col(f"t.{t_id}") == F.col("te_cur.ticket_id"), "left")
        .join(emp_lookup.alias("emp_cur"), F.col("te_cur.employee_id") == F.col("emp_cur.emp_id"), "left")
        .join(te_resp, F.col(f"t.{t_id}") == F.col("te_resp.ticket_id"), "left")
        .join(emp_lookup.alias("emp_resp"), F.col("te_resp.employee_id") == F.col("emp_resp.emp_id"), "left")
        .join(te_rev, F.col(f"t.{t_id}") == F.col("te_rev.ticket_id"), "left")
        .join(emp_lookup.alias("emp_rev"), F.col("te_rev.employee_id") == F.col("emp_rev.emp_id"), "left")
        .join(pr, F.col(f"t.{t_id}") == F.col("pr.ticket_id"), "left")
        .join(sa, F.col(f"t.{t_id}") == F.col("sa.ticket_id"), "left")
        .join(psa, F.col(f"t.{t_id}") == F.col("psa.ticket_id"), "left")
    )

    primary_expr = (
        F.when(F.col(f"t.{parent_fk}").isNull(), F.lit("Первичное")).otherwise(F.lit("Повторное"))
        if parent_fk
        else F.lit(None).cast("string")
    )
    sla_days = (
        F.datediff(F.col(f"t.{close_col}"), F.col(f"t.{reg_col}")) if close_col else F.lit(None).cast("int")
    )

    result = joined.select(
        _pick("t", number_col, "Номер обращения"),
        primary_expr.alias("Первичное обращение"),
        F.col("rr.repeat_reason").alias("Причина повторного обращения"),
        F.col("orig.name").alias("Канал поступления обращения"),
        F.col("subj.name").alias("Тема"),
        F.col("oi.office_name").alias("Офис Инициатор"),
        F.col("oi.agglomeration").alias("Агломерация Офис Инициатор"),
        F.col("oi.ownership_type").alias("Тип собственности Офис Инициатор"),
        F.col("cc.name").alias("Площадка КЦ"),
        _date("t", reg_col, "Дата регистрации"),
        F.col("subj.name").alias("Категория отзыва"),
        F.col("sa.subtopics").alias("Подкатегория отзыва"),
        F.col("ot.boi_code").alias("Код подразделения по BOI"),
        F.col("ot.office_name").alias("Офис, на который поступило обращение"),
        F.col("ot.agglomeration").alias("Агломерация Офис, на который поступило обращение"),
        F.col("ot.ownership_type").alias("Тип собственности Офис, на который поступило обращение"),
        F.col("emp_cur.emp_name").alias("Куратор МО"),
        F.col("emp_resp.emp_name").alias("Ответственный сотрудник"),
        F.col("emp_own.emp_name").alias("Ответственный"),
        F.col("doc.name").alias("Врач"),
        _pick("t", body_col, "Обращение"),
        F.col("pr.articles").alias("Артикул продукта"),
        _date("t", resp_date, "Ответ пациенту, дата"),
        _pick("t", conclusion_col, "Заключение"),
        _date("t", close_col, "Дата закрытия отзыва"),
        sla_days.alias("Общий срок с момента получения до момента закрытия"),
        F.col("emp_rev.emp_name").alias("Сотрудник, на которого оставлен отзыв"),
        _pick("t", essence_col, "Суть обращения"),
        _pick("t", inv_col, "Итоги расследования"),
        _pick("t", findings_col, "Выводы"),
        _pick("t", return_col, "Причины возврата (за чей счет)"),
        _pick("t", mo_pts, "Баллы МО"),
        _pick("t", emp_pts, "Баллы СОТР"),
        _pick("t", sat_col, "Удовлетворенность пациента"),
        F.col("st.name").alias("Статус обращения"),
        F.col("rt.name").alias("Способ ответа"),
        _pick("t", contact_id, "Contact ID"),
        _pick("t", patient_fio, "Пациент - ФИО"),
        _date("t", birth_col, "Дата рождения"),
        _pick("t", gender_col, "Пол"),
        _pick("t", phone_col, "Контактный телефон"),
        _pick("t", email_col, "Email"),
        _date("t", deadline_col, "Ответить в срок до"),
        _date("t", incident_col, "Дата инцидента"),
        _pick("t", contact_person, "ФИО контактного лица"),
        _pick("t", inz_col, "ИНЗ"),
        _date("t", inz_date, "Дата ИНЗ"),
        _pick("t", inz2_col, "ИНЗ 2"),
        _date("t", inz2_date, "Дата ИНЗ 2"),
        _pick("t", related_col, "Связанное обращение"),
        _pick("t", standard_col, "Стандартное обращение"),
        _pick("t", validity_col, "Обоснованность"),
        F.col("dec.name").alias("Решение по обращению"),
        F.col("psa.problem_sources").alias("Источник проблемы"),
        _pick("t", priority_col, "Приоритет"),
        F.col("at.name").alias("Тип обращения"),
        _pick("t", addinfo_col, "Дополнительная информация"),
        _pick("t", refund_col, "Возврат (сумма, руб.)"),
        _pick("t", bonus_col, "Бонусы (сумма)"),
        _pick("t", card_col, "Номер дисконтной карты"),
        _date("t", received_col, "Дата поступления"),
        _pick("t", retake_col, "Бесплатная пересдача"),
        _date("t", bonus_until, "Срок действия (бонусы)"),
        _pick("t", bonus_instead, "Бонусы вместо возврата (сумма)"),
        _pick("t", extra_ref, "Возврат доп. расходов (сумма, руб.)"),
        _pick("t", card_size, "Размер дисконтной карты"),
        _pick("t", coupon_col, "Купон"),
        _pick("t", coupon_nom, "Номинал купона (руб.)"),
        _pick("t", hosp_col, "Госпитализация"),
        _pick("t", child_risk, "Риск здоровья ребенка"),
        _pick("t", gov_threat, "Угроза обращения в гос. органы"),
    )

    return result.select(*EXPORT_COLUMNS)


def write_export(
    df: DataFrame,
    base_path: str,
    run_date: Optional[str] = None,
    write_csv: bool = True,
    csv_sep: str = ";",
    coalesce_partitions: int = 1,
) -> str:
    """Пишет Parquet (+ опционально CSV) в base_path/dt=YYYY-MM-DD/."""
    run_date = run_date or datetime.now().strftime("%Y-%m-%d")
    out_dir = f"{base_path.rstrip('/')}/dt={run_date}"
    parquet_path = f"{out_dir}/parquet"
    csv_path = f"{out_dir}/csv"

    out = df.coalesce(coalesce_partitions) if coalesce_partitions else df
    out.write.mode("overwrite").parquet(parquet_path)

    if write_csv:
        (
            out.write.mode("overwrite")
            .option("header", "true")
            .option("sep", csv_sep)
            .option("encoding", "UTF-8")
            .option("quoteAll", "true")
            .csv(csv_path)
        )

    return out_dir


def add_utf8_bom_marker(spark: SparkSession, csv_dir: str) -> None:
    """
    Spark не пишет BOM. Для Excel (utf-8-sig) создаём пустой маркер-файл
    или склеиваем part-файлы с BOM во внешнем шаге.
    На практике удобнее скачать CSV и открыть через Excel с UTF-8,
    либо склеить part-*.csv с BOM в отдельном bash/%sh параграфе ноутбука.
    """
    sc = spark.sparkContext
    Path = sc._gateway.jvm.org.apache.hadoop.fs.Path
    conf = sc._jsc.hadoopConfiguration()
    fs = Path(csv_dir).getFileSystem(conf)
    marker = Path(csv_dir.rstrip("/") + "/_UTF8_SIG_HINT")
    if not fs.exists(marker):
        out = fs.create(marker, True)
        out.write("Open CSV as UTF-8. For Excel utf-8-sig prepend BOM when concatenating parts.".encode("utf-8"))
        out.close()


def run_pipeline(
    spark: SparkSession,
    date_from: str,
    date_to: str,
    base_path: str = "/user/data/feedback_callcenters/exports",
    part_cur: str = PART_CURRENT,
    extra_parts: Optional[List[str]] = None,
    write_csv: bool = True,
    run_date: Optional[str] = None,
) -> Dict[str, object]:
    df = build_export(spark, date_from, date_to, part_cur=part_cur, extra_parts=extra_parts)
    row_count = df.count()
    out_dir = write_export(df, base_path=base_path, run_date=run_date, write_csv=write_csv)
    if write_csv:
        add_utf8_bom_marker(spark, f"{out_dir}/csv")
    return {"rows": row_count, "output": out_dir, "columns": df.columns}
