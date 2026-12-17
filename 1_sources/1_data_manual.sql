-- очищаем от лишних символов и оставляем уникальные значения для использования в разметке ручных корректировок
select 
	distinct
	operation_batch_id
	, lower(
		trim(
			regexp_replace(
				regexp_replace(
					concat(oper_batch_comment_txt, '_', oper_batch_comment_int_txt)
					,'(№|INC|INC_)?\d{5,10}','','g'
				)
			, '\s{2,}', ' ', 'g'
			)
		)
	) as batch_comment
from 
	**.dim_loyalty_##
where
	vld_to_dttm = '5999-01-01 00:00:00.000'