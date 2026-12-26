(function() {
    var type_impls = Object.fromEntries([["catalog",[]],["common_cache",[]],["common_meta",[]],["query",[]]]);
    if (window.register_type_impls) {
        window.register_type_impls(type_impls);
    } else {
        window.pending_type_impls = type_impls;
    }
})()
//{"start":55,"fragment_lengths":[14,20,19,13]}