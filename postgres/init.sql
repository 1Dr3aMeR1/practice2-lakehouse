CREATE TABLE public.accounts (
    account_id BIGINT PRIMARY KEY,
    owner_name TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('active', 'blocked', 'closed'))
);

INSERT INTO public.accounts VALUES
    (101, 'Анна', 'active'),
    (102, 'Борис', 'active');

-- FULL нужен, чтобы в CDC-событии удаления была старая строка целиком.
ALTER TABLE public.accounts REPLICA IDENTITY FULL;
CREATE PUBLICATION accounts_pub FOR TABLE public.accounts;
