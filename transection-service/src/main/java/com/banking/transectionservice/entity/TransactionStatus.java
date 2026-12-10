package com.banking.transectionservice.entity;


/**
 * Transection Lifecycle flow this her.....
 * Pending --> Processing --> Completed (clean transection her )
 *                        --> Pending_Verification (Suspicious detected)
 *                              --> Completed (Verification her)
 *                              --> Flagged (SAGA Refund)
 *                              --> Failed
 *                              -->Flagged
 * All Details her, How is this working, How to do
 */
public enum TransactionStatus {
    PENDING,
    PROCESSING,
    PENDING_VERIFICATION,
    COMPLETED,
    FAILED,
    FLAGGED
}
