-- Шаблон витрины выгрузки Feedback Tickets
-- Схема: resultsmanagement
--
-- ПЕРЕД ПРОДОМ: сверить имена колонок с DESCRIBE (sql/00_describe_tables.sql)
-- и обновить config/column_mapping.yaml.
--
-- Параметры (подставляются из Zeppelin / PySpark):
--   ${date_from}  — 'YYYY-MM-DD'
--   ${date_to}    — 'YYYY-MM-DD'
--   ${part_cur}   — обычно '9999-12'

WITH tickets AS (
  SELECT *
  FROM resultsmanagement.feedback_Tickets
  WHERE part_end_month = '${part_cur}'
    AND to_date(RegistrationDate) BETWEEN to_date('${date_from}') AND to_date('${date_to}')
),

subjects AS (
  SELECT Id, Name
  FROM resultsmanagement.feedback_Subjects
  WHERE part_end_month = '${part_cur}'
),

subtopics AS (
  SELECT Id, Name, SubjectId
  FROM resultsmanagement.feedback_Subtopics
  WHERE part_end_month = '${part_cur}'
),

ticket_subtopics AS (
  SELECT TicketId, SubtopicId
  FROM resultsmanagement.feedback_TicketSubtopics
  WHERE part_end_month = '${part_cur}'
),

statuses AS (
  SELECT Id, Name
  FROM resultsmanagement.feedback_Statuses
  WHERE part_end_month = '${part_cur}'
),

origins AS (
  SELECT Id, Name
  FROM resultsmanagement.feedback_Origins
  WHERE part_end_month = '${part_cur}'
),

call_centers AS (
  SELECT Id, Name
  FROM resultsmanagement.feedback_CallCenters
  WHERE part_end_month = '${part_cur}'
),

doctors AS (
  SELECT Id, FullName
  FROM resultsmanagement.feedback_Doctors
  WHERE part_end_month = '${part_cur}'
),

employees AS (
  SELECT Id, FullName
  FROM resultsmanagement.feedback_Employees
  WHERE part_end_month = '${part_cur}'
),

decisions AS (
  SELECT Id, Name
  FROM resultsmanagement.feedback_TicketDecisions
  WHERE part_end_month = '${part_cur}'
),

response_types AS (
  SELECT Id, Name
  FROM resultsmanagement.feedback_TicketResponseTypes
  WHERE part_end_month = '${part_cur}'
),

action_types AS (
  SELECT Id, Name
  FROM resultsmanagement.feedback_CorrectActionTypes
  WHERE part_end_month = '${part_cur}'
),

repeat_reasons AS (
  SELECT Id, Name, TicketId
  FROM resultsmanagement.feedback_TicketRepeatReasons
  WHERE part_end_month = '${part_cur}'
),

problem_sources AS (
  SELECT Id, Name
  FROM resultsmanagement.feedback_ProblemSources
  WHERE part_end_month = '${part_cur}'
),

ticket_problem_sources AS (
  SELECT TicketId, ProblemSourceId
  FROM resultsmanagement.feedback_TicketProblemSources
  WHERE part_end_month = '${part_cur}'
),

-- Офисы: роли уточняются после Discovery (IsInitiator / RoleType / OfficeRole)
offices AS (
  SELECT
    TicketId,
    OfficeName,
    Agglomeration,
    OwnershipType,
    BoiCode,
    IsInitiator,
    IsTarget
  FROM resultsmanagement.feedback_TicketsContactOffices
  WHERE part_end_month = '${part_cur}'
),

offices_init AS (
  SELECT * FROM offices WHERE IsInitiator = true OR IsInitiator = 1
),

offices_target AS (
  SELECT * FROM offices WHERE IsTarget = true OR IsTarget = 1
),

-- Сотрудники тикета по ролям (RoleName уточнить после Discovery)
ticket_emps AS (
  SELECT TicketId, EmployeeId, RoleName
  FROM resultsmanagement.feedback_TicketsEmployees
  WHERE part_end_month = '${part_cur}'
),

products AS (
  SELECT TicketId, concat_ws(', ', collect_set(cast(Article AS string))) AS Articles
  FROM resultsmanagement.feedback_TicketsProducts
  WHERE part_end_month = '${part_cur}'
  GROUP BY TicketId
),

subtopic_agg AS (
  SELECT
    ts.TicketId,
    concat_ws(', ', collect_set(st.Name)) AS SubtopicNames
  FROM ticket_subtopics ts
  JOIN subtopics st ON ts.SubtopicId = st.Id
  GROUP BY ts.TicketId
),

problem_source_agg AS (
  SELECT
    tps.TicketId,
    concat_ws(', ', collect_set(ps.Name)) AS ProblemSourceNames
  FROM ticket_problem_sources tps
  JOIN problem_sources ps ON tps.ProblemSourceId = ps.Id
  GROUP BY tps.TicketId
)

SELECT
  t.Number                                                      AS `Номер обращения`,
  CASE
    WHEN t.ParentTicketId IS NULL THEN 'Первичное'
    ELSE 'Повторное'
  END                                                           AS `Первичное обращение`,
  rr.Name                                                       AS `Причина повторного обращения`,
  o.Name                                                        AS `Канал поступления обращения`,
  subj.Name                                                     AS `Тема`,
  oi.OfficeName                                                 AS `Офис Инициатор`,
  oi.Agglomeration                                              AS `Агломерация Офис Инициатор`,
  oi.OwnershipType                                              AS `Тип собственности Офис Инициатор`,
  cc.Name                                                       AS `Площадка КЦ`,
  date_format(t.RegistrationDate, 'dd.MM.yyyy')                 AS `Дата регистрации`,
  subj.Name                                                     AS `Категория отзыва`,
  sa.SubtopicNames                                              AS `Подкатегория отзыва`,
  ot.BoiCode                                                    AS `Код подразделения по BOI`,
  ot.OfficeName                                                 AS `Офис, на который поступило обращение`,
  ot.Agglomeration                                              AS `Агломерация Офис, на который поступило обращение`,
  ot.OwnershipType                                              AS `Тип собственности Офис, на который поступило обращение`,
  emp_cur.FullName                                              AS `Куратор МО`,
  emp_resp.FullName                                             AS `Ответственный сотрудник`,
  emp_own.FullName                                              AS `Ответственный`,
  d.FullName                                                    AS `Врач`,
  t.Body                                                        AS `Обращение`,
  p.Articles                                                    AS `Артикул продукта`,
  date_format(t.PatientResponseDate, 'dd.MM.yyyy')              AS `Ответ пациенту, дата`,
  t.Conclusion                                                  AS `Заключение`,
  date_format(t.CloseDate, 'dd.MM.yyyy')                        AS `Дата закрытия отзыва`,
  datediff(t.CloseDate, t.RegistrationDate)                     AS `Общий срок с момента получения до момента закрытия`,
  emp_rev.FullName                                              AS `Сотрудник, на которого оставлен отзыв`,
  t.Essence                                                     AS `Суть обращения`,
  t.InvestigationResults                                        AS `Итоги расследования`,
  t.Findings                                                    AS `Выводы`,
  t.ReturnReason                                                AS `Причины возврата (за чей счет)`,
  t.MoPoints                                                    AS `Баллы МО`,
  t.EmployeePoints                                              AS `Баллы СОТР`,
  t.PatientSatisfaction                                         AS `Удовлетворенность пациента`,
  s.Name                                                        AS `Статус обращения`,
  rt.Name                                                       AS `Способ ответа`,
  t.ContactId                                                   AS `Contact ID`,
  t.PatientFullName                                             AS `Пациент - ФИО`,
  date_format(t.PatientBirthDate, 'dd.MM.yyyy')                 AS `Дата рождения`,
  t.PatientGender                                               AS `Пол`,
  t.PatientPhone                                                AS `Контактный телефон`,
  t.PatientEmail                                                AS `Email`,
  date_format(t.ResponseDeadline, 'dd.MM.yyyy')                 AS `Ответить в срок до`,
  date_format(t.IncidentDate, 'dd.MM.yyyy')                     AS `Дата инцидента`,
  t.ContactPersonFullName                                       AS `ФИО контактного лица`,
  t.Inz                                                         AS `ИНЗ`,
  date_format(t.InzDate, 'dd.MM.yyyy')                          AS `Дата ИНЗ`,
  t.Inz2                                                        AS `ИНЗ 2`,
  date_format(t.Inz2Date, 'dd.MM.yyyy')                         AS `Дата ИНЗ 2`,
  t.RelatedTicketNumber                                         AS `Связанное обращение`,
  t.IsStandard                                                  AS `Стандартное обращение`,
  t.Validity                                                    AS `Обоснованность`,
  dec.Name                                                      AS `Решение по обращению`,
  psa.ProblemSourceNames                                        AS `Источник проблемы`,
  t.Priority                                                    AS `Приоритет`,
  at.Name                                                       AS `Тип обращения`,
  t.AdditionalInfo                                              AS `Дополнительная информация`,
  t.RefundAmount                                                AS `Возврат (сумма, руб.)`,
  t.BonusAmount                                                 AS `Бонусы (сумма)`,
  t.DiscountCardNumber                                          AS `Номер дисконтной карты`,
  date_format(t.ReceivedDate, 'dd.MM.yyyy')                     AS `Дата поступления`,
  t.FreeRetake                                                  AS `Бесплатная пересдача`,
  date_format(t.BonusValidUntil, 'dd.MM.yyyy')                  AS `Срок действия (бонусы)`,
  t.BonusInsteadOfRefund                                        AS `Бонусы вместо возврата (сумма)`,
  t.ExtraExpensesRefund                                         AS `Возврат доп. расходов (сумма, руб.)`,
  t.DiscountCardSize                                            AS `Размер дисконтной карты`,
  t.Coupon                                                      AS `Купон`,
  t.CouponNominal                                               AS `Номинал купона (руб.)`,
  t.Hospitalization                                             AS `Госпитализация`,
  t.ChildHealthRisk                                             AS `Риск здоровья ребенка`,
  t.GovAppealThreat                                             AS `Угроза обращения в гос. органы`
FROM tickets t
LEFT JOIN subjects subj              ON t.SubjectId = subj.Id
LEFT JOIN statuses s                 ON t.StatusId = s.Id
LEFT JOIN origins o                  ON t.OriginId = o.Id
LEFT JOIN call_centers cc            ON t.CallCenterId = cc.Id
LEFT JOIN doctors d                  ON t.DoctorId = d.Id
LEFT JOIN decisions dec              ON t.DecisionId = dec.Id
LEFT JOIN response_types rt          ON t.ResponseTypeId = rt.Id
LEFT JOIN action_types at            ON t.ActionTypeId = at.Id
LEFT JOIN employees emp_own          ON t.ResponsibleEmployeeId = emp_own.Id
LEFT JOIN repeat_reasons rr          ON rr.TicketId = t.Id
LEFT JOIN offices_init oi            ON oi.TicketId = t.Id
LEFT JOIN offices_target ot          ON ot.TicketId = t.Id
LEFT JOIN ticket_emps te_cur         ON te_cur.TicketId = t.Id AND lower(te_cur.RoleName) LIKE '%куратор%'
LEFT JOIN employees emp_cur          ON te_cur.EmployeeId = emp_cur.Id
LEFT JOIN ticket_emps te_resp        ON te_resp.TicketId = t.Id AND lower(te_resp.RoleName) LIKE '%ответственн%сотруд%'
LEFT JOIN employees emp_resp         ON te_resp.EmployeeId = emp_resp.Id
LEFT JOIN ticket_emps te_rev         ON te_rev.TicketId = t.Id AND lower(te_rev.RoleName) LIKE '%отзыв%'
LEFT JOIN employees emp_rev          ON te_rev.EmployeeId = emp_rev.Id
LEFT JOIN products p                 ON p.TicketId = t.Id
LEFT JOIN subtopic_agg sa            ON sa.TicketId = t.Id
LEFT JOIN problem_source_agg psa     ON psa.TicketId = t.Id
;
