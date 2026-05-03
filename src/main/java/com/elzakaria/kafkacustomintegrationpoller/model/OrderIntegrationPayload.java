package com.elzakaria.kafkacustomintegrationpoller.model;


import lombok.ToString;

/// Model representing Order Integration payload
@ToString
public class OrderIntegrationPayload {
    private final int id;
    private OrderNotif before; // op_val = "0"
    private OrderNotif after;  // op_val = "1"
    private int partition;

    public OrderIntegrationPayload(int id) {
        this.id = id;
    }

    public void addNotif(OrderNotif notif) {
        if ("0".equals(notif.getOp_val())) {
            this.before = notif;
        } else if ("1".equals(notif.getOp_val())) {
            this.after = notif;
        }
    }

    public int getPartition() {
        return partition;
    }

    public void setPartition(int partition) {
        this.partition = partition;
    }
}
