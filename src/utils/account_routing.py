"""Resolve optional dedicated-account routing as one indivisible pair."""


def account_routing(subaccount, order_group_id):
    group = order_group_id.strip() if isinstance(order_group_id, str) else ''
    if type(subaccount) is int and 1 <= subaccount <= 63 and group:
        return subaccount, group
    return 0, None
