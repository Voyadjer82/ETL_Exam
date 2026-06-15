CREATE TABLE transactions_v2 (
    msno Utf8,
    payment_method_id Int32,
    payment_plan_days Int32,
    plan_list_price Int32,
    actual_amount_paid Int32,
    is_auto_renew Uint8,
    transaction_date Int32,
    membership_expire_date Int32,
    is_cancel Uint8,
    PRIMARY KEY (msno, transaction_date, membership_expire_date)
);