CREATE TABLE merchant_transactions (
    id VARCHAR(50) DEFAULT gen_random_uuid() PRIMARY KEY,
    store_number VARCHAR(30) NOT NULL,
    store_detail TEXT NOT NULL,
    transaction_date_time TIMESTAMP NOT NULL,
    detection_outcome TEXT NOT NULL,
    merchant_transaction TEXT NOT NULL,
    unique_transaction_id VARCHAR(50)
);

CREATE index store_number_index ON merchant_transactions(store_number);
CREATE index transaction_date_time_index ON merchant_transactions(transaction_date_time);
CREATE index unique_transaction_id_index ON merchant_transactions(unique_transaction_id);