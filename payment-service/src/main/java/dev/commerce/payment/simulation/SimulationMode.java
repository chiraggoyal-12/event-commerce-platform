package dev.commerce.payment.simulation;

public enum SimulationMode {
    /** Every charge succeeds. */
    SUCCESS,
    /** Every charge is declined (business failure -> saga compensation). */
    FAILURE,
    /** Charges are declined with probability {@code failureRate}. */
    RANDOM,
    /** The "gateway" hangs and then times out (technical failure -> retries -> DLQ). */
    TIMEOUT
}
