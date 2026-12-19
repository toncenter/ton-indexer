package crud

import (
	"context"
	"encoding/json"
	"fmt"
	"math/big"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/toncenter/ton-indexer/ton-index-go/index/models"
	"github.com/toncenter/ton-indexer/ton-index-go/index/rowdata"
)

func addNumericString(total *big.Int, amount string) {
	value, ok := new(big.Int).SetString(amount, 10)
	if !ok {
		return
	}
	total.Add(total, value)
}

func appendStakingUtimeFilters(query string, args []interface{}, argIdx int, column string, utimeReq models.UtimeParams) (string, []interface{}, int, error) {
	if utimeReq.StartUtime != nil && utimeReq.EndUtime != nil && *utimeReq.StartUtime > *utimeReq.EndUtime {
		return query, args, argIdx, models.IndexError{Code: 422, Message: "start_utime must be less than or equal to end_utime"}
	}
	if utimeReq.StartUtime != nil {
		query += fmt.Sprintf(" AND %s >= $%d", column, argIdx)
		args = append(args, int64(*utimeReq.StartUtime))
		argIdx++
	}
	if utimeReq.EndUtime != nil {
		query += fmt.Sprintf(" AND %s <= $%d", column, argIdx)
		args = append(args, int64(*utimeReq.EndUtime))
		argIdx++
	}
	return query, args, argIdx, nil
}

type eventQuery struct {
	sql          string
	args         []any
	byEventIndex bool
}

func newEventQuery(selectFrom string) eventQuery {
	return eventQuery{sql: selectFrom + " WHERE mc_seqno <= " + rowdata.FinalizedMC}
}

func (q *eventQuery) filter(column string, value any) {
	q.args = append(q.args, value)
	q.sql += fmt.Sprintf(" AND %s = $%d", column, len(q.args))
}

func queryEventPage[T any](db *DbClient, settings models.RequestSettings, times models.UtimeParams,
	page models.LimitParams, q eventQuery, utime func(*T) *uint64) ([]T, error) {
	query, args, _, err := appendStakingUtimeFilters(q.sql, q.args, len(q.args)+1, "tx_now", times)
	if err != nil {
		return nil, err
	}
	order := "desc"
	if page.Sort != nil {
		order, err = getSortOrder(*page.Sort)
		if err != nil {
			return nil, err
		}
	}
	query += " ORDER BY tx_now " + order + ", tx_lt " + order
	if q.byEventIndex {
		query += ", event_index " + order
	}
	pagination, err := limitQuery(page, settings)
	if err != nil {
		return nil, err
	}
	query += ", tx_hash " + order + pagination

	fc, release, err := db.acquireFedForRequest(settings)
	if err != nil {
		return nil, models.IndexError{Code: 500, Message: err.Error()}
	}
	defer release()
	route := routeCold
	if fc.federated {
		window := routeWindow{
			startUtime: (*uint64)(times.StartUtime), endUtime: (*uint64)(times.EndUtime),
			orderByNow: true, sortDesc: order == "desc",
		}
		route = classifyRoute(window, fc.split, fc.utimeMargin)
	}
	fetch := func(conn *pgxpool.Conn) ([]T, error) {
		ctx, cancel := requestContext(settings)
		defer cancel()
		rows, err := conn.Query(ctx, query, args...)
		if err != nil {
			return nil, err
		}
		return pgx.CollectRows(rows, pgx.RowToStructByName[T])
	}
	events, _, err := routedPage(fc, route, fetch, utime, pageLimit(page, settings), fc.split.Utime+fc.utimeMargin)
	if err != nil {
		return nil, models.IndexError{Code: 500, Message: err.Error()}
	}
	return events, nil
}

func (db *DbClient) GetNominatorPoolEvents(
	poolAddr string,
	nominatorAddr *string,
	utimeReq models.UtimeParams,
	limit *int32,
	settings models.RequestSettings,
) ([]models.NominatorPoolEvent, error) {
	q := newEventQuery(`SELECT tx_hash, tx_lt, tx_now AS utime, pool_address, nominator_address,
		event_type AS type, amount::text, balance_delta::text, pending_balance_delta::text,
		balance_before::text, balance_after::text, pending_balance_before::text, pending_balance_after::text,
		withdraw_request_before, withdraw_request_after FROM nominator_pool_events`)
	q.byEventIndex = true
	q.filter("pool_address", poolAddr)
	if nominatorAddr != nil {
		q.filter("nominator_address", *nominatorAddr)
	}
	return queryEventPage(db, settings, utimeReq, models.LimitParams{Limit: limit}, q,
		func(e *models.NominatorPoolEvent) *uint64 { return &e.Utime })
}

func (db *DbClient) GetNominatorRewards(
	nominatorAddr string,
	poolAddr string,
	utimeReq models.UtimeParams,
	limit *int32,
	settings models.RequestSettings,
) (*models.NominatorRewardsResponse, error) {
	q := newEventQuery(`SELECT tx_hash, tx_lt, tx_now AS utime, amount::text AS reward,
		balance_before::text AS stake_before FROM nominator_pool_events`)
	q.byEventIndex = true
	q.filter("nominator_address", nominatorAddr)
	q.filter("pool_address", poolAddr)
	q.filter("event_type", "reward")
	rewards, err := queryEventPage(db, settings, utimeReq, models.LimitParams{Limit: limit}, q,
		func(r *models.NominatorReward) *uint64 { return &r.Utime })
	if err != nil {
		return nil, err
	}
	totalOnPage := new(big.Int)
	for _, reward := range rewards {
		addNumericString(totalOnPage, reward.Reward)
	}
	return &models.NominatorRewardsResponse{
		TotalOnPage: totalOnPage.String(),
		Rewards:     rewards,
		StartUtime:  utimeReq.StartUtime,
		EndUtime:    utimeReq.EndUtime,
	}, nil
}

func (db *DbClient) GetNominatorPoolValidatorEvents(
	validatorAddr *string,
	poolAddr *string,
	eventType *string,
	utimeReq models.UtimeParams,
	limit *int32,
	settings models.RequestSettings,
) ([]models.NominatorPoolValidatorEvent, error) {
	q := newEventQuery(`SELECT tx_hash, tx_lt, tx_now AS utime, pool_address, validator_address,
		event_type AS type, amount::text, balance_delta::text, balance_before::text, balance_after::text,
		query_id::text, cycle_start, validator_reward_share FROM nominator_pool_validator_events`)
	if validatorAddr != nil {
		q.filter("validator_address", *validatorAddr)
	}
	if poolAddr != nil {
		q.filter("pool_address", *poolAddr)
	}
	if eventType != nil {
		q.filter("event_type", *eventType)
	}
	return queryEventPage(db, settings, utimeReq, models.LimitParams{Limit: limit}, q,
		func(e *models.NominatorPoolValidatorEvent) *uint64 { return &e.Utime })
}

func (db *DbClient) GetNominatorPoolValidatorRewards(
	validatorAddr string,
	poolAddr string,
	utimeReq models.UtimeParams,
	limit *int32,
	settings models.RequestSettings,
) (*models.NominatorPoolValidatorRewardsResponse, error) {
	q := newEventQuery(`SELECT tx_hash, tx_lt, tx_now AS utime, amount::text AS reward,
		balance_before::text, cycle_start, query_id::text FROM nominator_pool_validator_events`)
	q.filter("validator_address", validatorAddr)
	q.filter("pool_address", poolAddr)
	q.filter("event_type", "reward")
	rewards, err := queryEventPage(db, settings, utimeReq, models.LimitParams{Limit: limit}, q,
		func(r *models.NominatorPoolValidatorReward) *uint64 { return &r.Utime })
	if err != nil {
		return nil, err
	}
	totalOnPage := new(big.Int)
	for _, reward := range rewards {
		addNumericString(totalOnPage, reward.Reward)
	}
	return &models.NominatorPoolValidatorRewardsResponse{
		StartUtime:  utimeReq.StartUtime,
		EndUtime:    utimeReq.EndUtime,
		TotalOnPage: totalOnPage.String(),
		Rewards:     rewards,
	}, nil
}

func (db *DbClient) GetNominatorPools(nominatorAddr string, settings models.RequestSettings) ([]models.NominatorPoolPosition, error) {
	ctx, cancelCtx := context.WithTimeout(context.Background(), settings.Timeout)
	defer cancelCtx()

	if db.Kvrocks != nil {
		pools, err := db.Kvrocks.QueryNominatorPoolsByNominator(ctx, nominatorAddr)
		if err != nil {
			return nil, models.IndexError{Code: 500, Message: err.Error()}
		}
		return pools, nil
	}

	conn, release, err := db.stateSnapshot(settings)
	if err != nil {
		return nil, models.IndexError{Code: 500, Message: err.Error()}
	}
	defer release()

	contains, err := json.Marshal([]map[string]string{{"address": nominatorAddr}})
	if err != nil {
		return nil, models.IndexError{Code: 500, Message: err.Error()}
	}

	query := `
		SELECT p.address, nominator->>'balance', nominator->>'pending_balance'
		FROM nominator_pools p
		CROSS JOIN LATERAL jsonb_array_elements(p.active_nominators) nominator
		WHERE p.destroyed = false
		  AND p.active_nominators @> $1::jsonb
		  AND nominator->>'address' = $2
		ORDER BY p.address
	`

	rows, err := conn.Query(ctx, query, string(contains), nominatorAddr)
	if err != nil {
		return nil, models.IndexError{Code: 500, Message: err.Error()}
	}
	defer rows.Close()

	result := []models.NominatorPoolPosition{}
	for rows.Next() {
		var item models.NominatorPoolPosition
		if err := rows.Scan(&item.PoolAddress, &item.Balance, &item.PendingBalance); err != nil {
			return nil, models.IndexError{Code: 500, Message: err.Error()}
		}
		result = append(result, item)
	}
	if err := rows.Err(); err != nil {
		return nil, models.IndexError{Code: 500, Message: err.Error()}
	}

	return result, nil
}

func (db *DbClient) GetPool(poolAddr string, settings models.RequestSettings) (*models.NominatorPoolInfo, error) {
	ctx, cancelCtx := context.WithTimeout(context.Background(), settings.Timeout)
	defer cancelCtx()

	if db.Kvrocks != nil {
		poolInfo, err := db.Kvrocks.GetNominatorPool(ctx, poolAddr)
		if err != nil {
			return nil, models.IndexError{Code: 500, Message: err.Error()}
		}
		if poolInfo == nil {
			return nil, models.IndexError{Code: 404, Message: "Pool not found"}
		}
		return poolInfo, nil
	}

	conn, release, err := db.stateSnapshot(settings)
	if err != nil {
		return nil, models.IndexError{Code: 500, Message: err.Error()}
	}
	defer release()

	query := `
		SELECT state, stake_amount_sent::text, validator_amount::text, validator_address,
		       validator_reward_share, max_nominators_count, min_validator_stake::text,
		       min_nominator_stake::text, nominators_count, active_nominators
		FROM nominator_pools
		WHERE address = $1 AND destroyed = false
		LIMIT 1
	`

	poolInfo := models.NominatorPoolInfo{}
	var activeNominatorsRaw []byte
	err = conn.QueryRow(ctx, query, poolAddr).Scan(
		&poolInfo.State,
		&poolInfo.StakeAmountSent,
		&poolInfo.ValidatorAmount,
		&poolInfo.ValidatorAddress,
		&poolInfo.ValidatorRewardShare,
		&poolInfo.MaxNominatorsCount,
		&poolInfo.MinValidatorStake,
		&poolInfo.MinNominatorStake,
		&poolInfo.NominatorsCount,
		&activeNominatorsRaw,
	)
	if err != nil {
		if err == pgx.ErrNoRows {
			return nil, models.IndexError{Code: 404, Message: "Pool not found"}
		}
		return nil, models.IndexError{Code: 500, Message: err.Error()}
	}
	if err := json.Unmarshal(activeNominatorsRaw, &poolInfo.ActiveNominators); err != nil {
		return nil, models.IndexError{Code: 500, Message: fmt.Sprintf("Failed to decode pool nominators: %v", err)}
	}
	return &poolInfo, nil
}
