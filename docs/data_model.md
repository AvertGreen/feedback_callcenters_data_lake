# Каталог таблиц Feedback (resultsmanagement)

Все таблицы партиционированы по `part_end_month`.  
Для актуального среза обычно: `part_end_month = '9999-12'`.

## Связи (логическая модель, уточняется после Discovery)

```text
feedback_Tickets
  ├─ SubjectId            → feedback_Subjects
  ├─ StatusId             → feedback_Statuses
  ├─ OriginId             → feedback_Origins
  ├─ CallCenterId         → feedback_CallCenters
  ├─ DoctorId             → feedback_Doctors
  │                         └─ ContactTitleId → feedback_ContactTitles
  ├─ DecisionId           → feedback_TicketDecisions
  ├─ ResponseTypeId       → feedback_TicketResponseTypes
  ├─ ActionTypeId         → feedback_CorrectActionTypes
  ├─ ResponsibleEmployeeId→ feedback_Employees
  │
  ├─ feedback_TicketSubtopics       → feedback_Subtopics
  ├─ feedback_TicketProblemSources  → feedback_ProblemSources
  ├─ feedback_TicketRepeatReasons
  ├─ feedback_TicketsContactOffices
  ├─ feedback_TicketsEmployees      → feedback_Employees
  ├─ feedback_TicketSpecialMarks    → feedback_SpecialMarks
  └─ feedback_TicketsProducts
```

FK-имена выше — гипотезы; точные колонки смотрите в `DESCRIBE` (ноутбук, параграф Discovery).
