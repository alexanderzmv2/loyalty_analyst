-- часть данных скрыта "*"
-- основной скрипт для выгрузки данных из витрины токенизации баллов
with 
_tech_stores as (
	select 
		point_mvnt_initial_dt
		, lf_pmnt_rk
		, st_owner_desc
		, st_mvnt_nm
	from 
		*cb.*nt_movement_fin
	where 
		1=1
		and point_mvnt_initial_dt between '{date_from}'::date - interval '35 days' and '{date_to}'::date
		and point_mvnt_dt between '{date_from}'::date and '{date_to}'::date
		and point_duration_code in ('bon/','endl/','expr/')
		and 
			(
			st_owner_desc in ('**')
						  or
			st_mvnt_nm in ('**')
			)
		and delete_flg = 0
)
select 
	date_trunc('month', p.point_mvnt_dt)::date dt_month
	,p.promo_own_iss_owner_nm
	,regexp_replace(p.promo_iss_owner_nm, E'[\n]+', '', 'g' ) as promo_iss_owner_nm
	,b.operation_batch_id
	,p.point_duration_desc
	,p.point_mvnt_type_desc
	,p.prtnr_owner_nm
	,_ts.st_owner_desc
	,p.prtnr_nm
	,_ts.st_mvnt_nm
	,p.division_nm
	,case 
		when 
			(
				p.promo_own_iss_owner_nm like any(array['Базовые*%','Любимые*%'])
			) 
			then ac.promo_action_chain_nm
	end promo_action_chain_nm
	, sum(p.point_rub_amt) as  point_rub_amt
from
	*cb.*ement_x_promo p
left join
	_tech_stores _ts
		on 1=1
		and p.point_mvnt_initial_dt = _ts.point_mvnt_initial_dt
		and p.lf_pmnt_rk = _ts.lf_pmnt_rk
left join 
	*OTION_ACTION_CHAIN ac 
		on 1=1
		and p.promo_action_chain_rk =  ac.promo_action_chain_rk
		and valid_to_dttm = '5999-01-01 00:00:00.000'
		and ac.delete_flg = 0
left join
	*OPERATION_BATCH b
		on p.operation_batch_rk =  b.loyaoperation_batch_rk
		and b.valid_to_dttm = '5999-01-01 00:00:00.000'
where
	1=1
	and p.point_mvnt_dt between '{date_from}'::date and '{date_to}'::date
	and p.delete_flg = 0
group by 
	1,2,3,4,5,6,7,8,9,10,11,12