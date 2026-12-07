{{ get_versioned_slice(
    'raw', 'a',
    ['pk', 'bk_fct', 'bk_d', 'bk_rest', 'valid_from', 'valid_to'],
    left_version_id=var('prev_wm'),
    right_version_id=var('wm')
) }}