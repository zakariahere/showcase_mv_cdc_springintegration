package com.elzakaria.kafkacustomintegrationpoller.model;


/// Model representing Order Integration payload
public class OrderIntegrationPayload {
    private final int id;
    private OrderNotif before; // op_val = "0"
    private OrderNotif after;  // op_val = "1"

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
}
