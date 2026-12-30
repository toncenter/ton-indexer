CREATE INDEX filtered_lt_rum ON actions USING rum (action_type_keys(accounts,trace_root_account,type) rum_anyarray_addon_ops, trace_end_lt rum_int8_attach_ops)
 WITH (attach='trace_end_lt',to='action_type_keys',order_by_attach=true);
CREATE INDEX filtered_ut_rum ON actions USING rum (action_type_keys(accounts,trace_root_account,type) rum_anyarray_addon_ops, trace_end_utime rum_int8_attach_ops)
 WITH (attach='trace_end_utime',to='action_type_keys',order_by_attach=true);
