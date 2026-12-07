{{ get_versioned_slice(
    'raw', 'b',
    ['pk', 'bk_c', 'bk_rest', 'valid_from', 'valid_to'],
    left_version_id=var('prev_wm'),
    right_version_id=var('wm')
) }}