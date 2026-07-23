-- Пример чтения справочника с партициями (как в Hue)
-- Актуально: part_end_month = '9999-12'

SELECT *
FROM resultsmanagement.feedback_CallCenters
WHERE part_end_month = '9999-12'
   OR part_end_month = '2025-05'
   OR part_end_month = '2023-05'
LIMIT 100;
