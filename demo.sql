-- Меняем владельца и статус счёта.
UPDATE accounts SET owner_name = 'Дмитрий' WHERE account_id = 101;
UPDATE accounts SET status = 'blocked' WHERE account_id = 101;

-- Проверяем удаление и добавление.
DELETE FROM accounts WHERE account_id = 102;
INSERT INTO accounts VALUES (103, 'Виктор', 'active');

-- Значение прежнее: дополнительной версии в истории быть не должно.
UPDATE accounts SET owner_name = owner_name WHERE account_id = 101;
