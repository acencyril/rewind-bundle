<?php

declare(strict_types=1);

namespace Acencyril\RewindBundle;

use Acencyril\RewindBundle\Doctrine\NativeWrite;
use Acencyril\RewindBundle\Doctrine\Relations;
use Acencyril\RewindBundle\Doctrine\Rows;
use Doctrine\DBAL\Connection;
use Doctrine\DBAL\Driver\Result;
use Doctrine\DBAL\ParameterType;
use Doctrine\DBAL\Platforms\AbstractMySQLPlatform;
use Doctrine\DBAL\Platforms\PostgreSQLPlatform;
use Doctrine\DBAL\Platforms\SQLitePlatform;
use Doctrine\ORM\EntityManagerInterface;
use Doctrine\ORM\PersistentCollection;
use Symfony\Contracts\Service\ResetInterface;

/**
 * Knows which tool call is running, and records what it changes. The rows are read before Doctrine
 * writes them, read again just before the transaction is committed, and the difference is written
 * in that same transaction: a change is never saved without its undo, nor the other way round.
 */
final class Recorder implements ResetInterface
{
    private const PROCEDURE = 'whatever a stored procedure writes to';

    /** @var \WeakMap<object, list<RunningCall>> the calls running, innermost last, per fiber (parallel tool calls do not mix) */
    private \WeakMap $running;
    private readonly object $main;
    private ?string $run = null;
    private bool $own = false;
    /** @var \WeakMap<EntityManagerInterface, Relations> */
    private \WeakMap $relations;
    /** @var list<string> */
    private readonly array $ignored;

    /**
     * @param string       $connectionName the one connection whose changes are recorded
     * @param list<string> $ignoredTables  neither recorded nor mentioned (sessions, message queue…)
     * @param (\Closure(): EntityManagerInterface)|null $em whose mapping says how the rows a plain SQL query changes are told apart
     * @param int          $nativeRows     how many rows may be read to follow a plain SQL query; past that, it is mentioned, not recorded. 0: none is
     */
    public function __construct(private readonly ActionStore $store, private readonly CurrentUser $user, private readonly string $connectionName = 'default', array $ignoredTables = [], private readonly ?\Closure $em = null, private readonly int $nativeRows = 5000)
    {
        $this->running = new \WeakMap();
        $this->relations = new \WeakMap();
        $this->main = new \stdClass();
        $this->ignored = array_map(Row::table(...), $ignoredTables);
    }

    /** @param array<string, mixed> $arguments */
    public function start(string $tool, array $arguments, ?string $class = null, ?string $method = null, ?string $cannotUndo = null, bool $compensable = false): RunningCall
    {
        $call = new RunningCall(bin2hex(random_bytes(6)), $tool, $this->run(), $this->user->identifier(), $arguments, $class, $method, $cannotUndo, $compensable);
        $this->running[$this->fiber()] = [...($this->running[$this->fiber()] ?? []), $call];

        return $call;
    }

    /** The innermost call of this fiber ended. @return ?string the action's id, null if it changed nothing that can be told */
    public function end(string $outcome, mixed $result = null): ?string
    {
        $calls = $this->running[$this->fiber()] ?? [];
        $call = array_pop($calls);
        $this->running[$this->fiber()] = $calls;
        if (null === $call) {
            return null;
        }

        return $this->quietly(fn (): ?string => $this->close($call, $outcome, $result));
    }

    /** Every call made until the next one belongs to this run: a conversation, a job. By default, one run per HTTP request, command or message. */
    public function useRun(?string $run): void
    {
        $this->run = $run;
    }

    public function run(): string
    {
        return $this->run ??= bin2hex(random_bytes(6));
    }

    public function current(): ?RunningCall
    {
        $calls = $this->running[$this->fiber()] ?? [];

        return $calls[array_key_last($calls) ?? -1] ?? null;
    }

    /**
     * What the undo itself writes is not a change to record.
     *
     * @template T
     *
     * @param \Closure(): T $work
     *
     * @return T
     */
    public function quietly(\Closure $work): mixed
    {
        [$before, $this->own] = [$this->own, true];
        try {
            return $work();
        } finally {
            $this->own = $before;
        }
    }

    public function isWritingItsOwn(): bool
    {
        return $this->own;
    }

    public function relations(EntityManagerInterface $em): Relations
    {
        return $this->relations[$em] ??= new Relations($em);
    }

    public function reset(): void
    {
        $this->running = new \WeakMap();
        $this->run = null;
        $this->own = false;
    }

    /** onFlush: Doctrine is about to write. The rows as they are now. */
    public function beforeFlush(EntityManagerInterface $em): void
    {
        $call = $this->current();
        if (null === $call || $this->own || $em->getConnection() !== $this->store->connection()) {
            return;
        }
        $plan = $call->flush = new PendingFlush(++$call->flushes, $em);
        $plan->read = fn () => $this->quietly(function () use ($em, $plan): void {
            $relations = $this->relations($em);
            $rows = new Rows($em->getConnection(), $relations);
            $uow = $em->getUnitOfWork();
            foreach ($uow->getScheduledEntityInsertions() as $entity) {
                foreach ($relations->tablesOf($em->getClassMetadata($entity::class)) as $table) {
                    $plan->tables[Row::table($table)] = true;
                }
            }
            foreach ($uow->getScheduledEntityUpdates() as $entity) {
                foreach ($relations->tablesOf($em->getClassMetadata($entity::class)) as $table) {
                    $this->watch($plan, $rows, $relations, $table, $relations->keyOf($entity));
                }
            }
            foreach ($uow->getScheduledEntityDeletions() as $entity) {
                foreach ($relations->tablesOf($em->getClassMetadata($entity::class)) as $table) {
                    $plan->tables[Row::table($table)] = true;
                }
                $plan->deleting = spl_object_id($entity);
                foreach (array_reverse($relations->tablesOf($em->getClassMetadata($entity::class))) as $table) {
                    $this->watchDeleted($plan, $rows, $relations, $table, $relations->keyOf($entity));
                }
            }
            foreach ([...$uow->getScheduledCollectionUpdates(), ...$uow->getScheduledCollectionDeletions()] as $collection) {
                \assert($collection instanceof PersistentCollection);
                $mapping = $collection->getMapping();
                $owner = $collection->getOwner();
                if (null === $owner || !$mapping->isManyToMany() || !$mapping->isOwningSide()) {
                    continue;
                }
                $table = $relations->joinTable($em->getClassMetadata($owner::class), $mapping->fieldName);
                $plan->tables[Row::table($table)] = true;
                if (!$uow->isScheduledForInsert($owner)) {
                    $this->watchLinks($plan, $rows, $relations, $table, $relations->keyOf($owner), $mapping->joinTable->joinColumns, $em, $owner);
                } else {
                    $plan->newOwners[] = [$table, $owner, $mapping->joinTable->joinColumns];
                }
            }
        });
        if ($em->getConnection()->isTransactionActive()) {
            $this->readBefore($plan);
        }
    }

    /** The transaction has begun: the rows are read, and locked, inside it, so nobody changes them between this reading and Doctrine's write. */
    public function began(string $connection): void
    {
        if ($connection === $this->connectionName && !$this->own && null !== $plan = $this->current()?->flush) {
            $this->readBefore($plan);
        }
    }

    private function readBefore(PendingFlush $plan): void
    {
        [$read, $plan->read] = [$plan->read, null];
        null !== $read && $read();
    }

    /** Doctrine inserted this entity: the order matters to take them back. */
    public function inserted(object $entity): void
    {
        if (null !== $plan = $this->current()?->flush) {
            $plan->inserted[] = $entity;
        }
    }

    public function removed(object $entity): void
    {
        if (null !== $plan = $this->current()?->flush) {
            $plan->removed[spl_object_id($entity)] = \count($plan->removed);
        }
    }

    /** Everything is written, nothing is committed yet: the rows as they became. */
    public function beforeCommit(?string $connection = null): void
    {
        $call = $this->current();
        if (null === $call || $this->own || (null !== $connection && $connection !== $this->connectionName) || null === $plan = $call->flush) {
            return;
        }
        $call->flush = null;
        $this->settle($call, $plan);
    }

    /** The difference between the rows read before and what they are now, written down. */
    private function settle(RunningCall $call, PendingFlush $plan): void
    {
        $this->quietly(function () use ($call, $plan): void {
            $relations = $this->relations($plan->em);
            $rows = new Rows($plan->em->getConnection(), $relations);
            $changes = [];
            foreach ($plan->inserted as $entity) {
                foreach ($relations->tablesOf($plan->em->getClassMetadata($entity::class)) as $table) {
                    foreach ($rows->find($table, $relations->keyOf($entity)) as $row) {
                        $changes[] = new Change($plan->number, Change::INSERT, $table, self::key($row, $relations->key($table)), null, $row);
                    }
                }
            }
            $order = static fn (array $w): int => null === $w['deleting'] ? -1 : ($plan->removed[$w['deleting']] ?? -1);
            uasort($plan->watched, static fn (array $a, array $b): int => $order($a) <=> $order($b));
            array_push($changes, ...$plan->found);
            foreach ($plan->added as [$table, $row]) {
                $changes[] = [] === $relations->key($table)
                    ? new Change($plan->number, Change::LINK, $table, $row, null, $row)
                    : new Change($plan->number, Change::INSERT, $table, self::key($row, $relations->key($table)), null, $row);
            }
            foreach ($plan->watched as ['table' => $table, 'key' => $key, 'row' => $before]) {
                $after = $rows->find($table, $key, exact: true)[0] ?? null;
                if (null === $after) {
                    $changes[] = new Change($plan->number, Change::DELETE, $table, $key, $before, null);
                } elseif ([] !== ($change = new Change($plan->number, Change::UPDATE, $table, $key, $before, $after))->columns()) {
                    $changes[] = $change;
                }
            }
            foreach ($plan->newOwners as [$table, $owner, $columns]) {
                $this->watchLinks($plan, $rows, $relations, $table, $relations->keyOf($owner), $columns, $plan->em, $owner, false);
            }
            foreach ($plan->links as $link) {
                ['table' => $table, 'where' => $where, 'rows' => $before] = $link;
                $exact = $link['exact'] ?? false;
                $after = self::keyed($rows->find($table, $where, exact: $exact));
                foreach (array_diff_key($after, $before) as $row) {
                    $changes[] = new Change($plan->number, Change::LINK, $table, $row, null, $row);
                }
                foreach (array_diff_key($before, $after) as $row) {
                    $changes[] = new Change($plan->number, Change::UNLINK, $table, $row, $row, null);
                }
            }
            $this->write($call, self::unique($changes));
        });
    }

    /** The transaction did not go through: nothing of this flush exists. */
    public function rolledBack(string $connection): void
    {
        if ($connection === $this->connectionName && !$this->own && null !== $call = $this->current()) {
            $call->flush = null;
        }
    }

    /**
     * A query is about to run. If it writes in plain SQL during a tool call, the rows it is about to change
     * are read first, with its own WHERE, and the difference is saved in the same transaction. A query that
     * is not understood, or that touches too many rows, runs as it would have and is mentioned.
     *
     * @template T of Result|int|string
     *
     * @param array<int|string, array{mixed, mixed}> $bound
     * @param \Closure(): T                          $run
     * @param bool                                   $plainTransaction a transaction was opened in plain SQL: ours cannot be
     * @param \Closure(): (int|string|null)          $lastId
     *
     * @return T
     */
    public function native(string $connection, string $sql, array $bound, \Closure $run, bool $plainTransaction, \Closure $lastId): Result|int|string
    {
        $call = $this->current();
        if (null === $call || $this->own || null === $table = $this->writtenTo($call, $connection, $sql)) {
            return $run();
        }
        if ($connection !== $this->connectionName || $plainTransaction || 0 === $this->nativeRows || null === $this->em) {
            $result = $run();
            $call->untracked[$connection === $this->connectionName ? $table : $table.' ('.$connection.')'] = true;

            return $result;
        }
        if (self::PROCEDURE === $table) {
            $call->untracked[$table] = true;

            return $run();
        }
        $write = NativeWrite::parse($sql);
        $em = ($this->em)();
        $relations = $this->relations($em);
        $c = $this->store->connection();
        $platform = $c->getDatabasePlatform();
        $mine = !$c->isTransactionActive();
        $mine && $this->quietly($c->beginTransaction(...));
        try {
            $relations->knows($table) || $this->attempt(static function () use ($relations): bool {
                $relations->learn();

                return true;
            });
            $plan = new PendingFlush(++$call->flushes, $em);
            // an INSERT can only be looked for afterwards: whether that will work must be known before
            $adding = null !== $write && NativeWrite::INSERT === $write->operation && $this->canFindAdded($relations, $write, $bound);
            $reading = null !== $write && NativeWrite::INSERT !== $write->operation && $this->attempt(fn (): bool => $this->readTargets($plan, $relations, $write, $bound));
            $adding || $reading || $plan = new PendingFlush($call->flushes, $em);
            $whole = !$adding && !$reading && $this->attempt(fn (): bool => $this->readTables($plan, $relations, $sql, $table));
            $result = $run();
            // asked at once: the next query, a savepoint included, makes MySQL forget it. PostgreSQL keeps it, and refuses the question when there is none
            $id = $platform instanceof PostgreSQLPlatform || 1 !== preg_match('/^\s*(?:INSERT|REPLACE)\b/i', $sql) ? null : $lastId();
            $count = $result instanceof Result ? $result->rowCount() : $result;
            $followed = match (true) {
                $adding => $this->attempt(fn (): bool => $this->findAdded($plan, $relations, $write, $bound, $id)),
                $reading => $this->sameRows($plan, $relations, $write, $count),
                $whole => $this->attempt(fn (): bool => $this->compareTables($plan, $relations, (int) $count)),
                default => false,
            };
            if ($followed) {
                $this->settle($call, $plan);
            } else {
                $call->untracked[$table] = true;
            }
        } catch (\Throwable $e) {
            $mine && $this->quietly(static fn () => $c->isTransactionActive() && $c->rollBack());
            throw $e;
        }
        $mine && $this->quietly($c->commit(...));

        return $result;
    }

    /** A tool took the PDO object behind Doctrine: what it does with it is out of sight. */
    public function bypassed(string $connection): void
    {
        if (!$this->own && null !== $call = $this->current()) {
            $call->untracked['the database, through its driver directly'.($connection === $this->connectionName ? '' : ' ('.$connection.')')] = true;
        }
    }

    /** The whole of the tables a query may write to, when it does not say which rows: a join, an upsert, INSERT … SELECT. */
    private function readTables(PendingFlush $plan, Relations $relations, string $sql, string $table): bool
    {
        $c = $this->store->connection();
        $platform = $c->getDatabasePlatform();
        $mysql = $platform instanceof AbstractMySQLPlatform;
        if ($mysql && (1 === preg_match('/^\s*TRUNCATE\b/i', $sql) || str_contains(rtrim($sql, "; \t\n\r"), ';'))) {
            return false; // it would end the transaction, or may
        }
        $tables = NativeWrite::mayWriteTo($sql, $table, $relations->names(), $mysql);
        if ([] === $tables) {
            return false;
        }
        $deletes = 1 !== preg_match('/^\s*INSERT\b/i', $sql);
        for ($i = 0; isset($tables[$i]); ++$i) {
            if (!$relations->knows($tables[$i])) {
                return false;
            }
            foreach ($deletes ? $relations->pointingAt($tables[$i]) : [] as $foreign) {
                if (($foreign['join'] || \in_array($foreign['onDelete'], ['CASCADE', 'SET NULL'], true)) && !\in_array(Row::table($foreign['table']), $tables, true)) {
                    $tables[] = Row::table($foreign['table']);
                }
            }
        }
        $left = $this->nativeRows;
        foreach ($tables as $name) {
            $name = $relations->sql($name);
            // nobody else writes to it meanwhile: what differs afterwards is this query's work. Busy: not waited for
            $platform instanceof PostgreSQLPlatform && $c->executeStatement('LOCK TABLE '.$name.' IN SHARE ROW EXCLUSIVE MODE NOWAIT');
            $rows = $c->fetchAllAssociative('SELECT * FROM '.$name.' LIMIT '.($left + 1).($mysql ? ' FOR UPDATE' : ''));
            if (0 > $left -= \count($rows)) {
                return false;
            }
            $plan->tablesBefore[$name] = $this->byKey($rows, $relations, $name);
            if (\count($plan->tablesBefore[$name]) !== \count($rows)) {
                return false; // no key, and two rows alike
            }
        }

        return true;
    }

    private function compareTables(PendingFlush $plan, Relations $relations, int $count): bool
    {
        $c = $this->store->connection();
        $added = $changed = $removed = [];
        foreach (self::referredFirst(array_keys($plan->tablesBefore), static function (string $table) use ($relations, $plan): array {
            $names = [];
            foreach ($relations->pointingAt($table) as $foreign) {
                $relations->knows($foreign['table']) && isset($plan->tablesBefore[$relations->sql($foreign['table'])]) && $names[] = $relations->sql($foreign['table']);
            }

            return $names;
        }) as $table) {
            $before = $plan->tablesBefore[$table];
            $read = $c->fetchAllAssociative('SELECT * FROM '.$table);
            $after = $this->byKey($read, $relations, $table);
            if (\count($after) !== \count($read)) {
                return false;
            }
            $columns = $relations->key($table);
            $key = static fn (array $row): array => [] === $columns ? $row : self::key($row, $columns);
            foreach (self::rowsReferredFirst(array_diff_key($after, $before), $relations, $table) as $row) {
                $added[] = new Change($plan->number, [] === $columns ? Change::LINK : Change::INSERT, $table, $key($row), null, $row);
            }
            $gone = [];
            foreach (array_reverse(self::rowsReferredFirst(array_diff_key($before, $after), $relations, $table)) as $row) {
                $gone[] = new Change($plan->number, [] === $columns ? Change::UNLINK : Change::DELETE, $table, $key($row), $row, null);
            }
            $removed = [...$gone, ...$removed]; // those that point at others first: put back last
            foreach (array_intersect_key($after, $before) as $id => $row) {
                if ([] !== ($change = new Change($plan->number, Change::UPDATE, $table, $key($row), $before[$id], $row))->columns()) {
                    $changed[] = $change;
                }
            }
        }
        if (\count($added) + \count($removed) + \count($changed) > $this->nativeRows) {
            return false;
        }
        // the rows were locked, but MySQL may have let another connection add some
        if ($c->getDatabasePlatform() instanceof AbstractMySQLPlatform && \count($added) > $count) {
            return false;
        }
        $plan->found = [...$added, ...$changed, ...$removed];

        return true;
    }

    /**
     * @param list<array<string, mixed>> $rows
     *
     * @return array<string, array<string, mixed>>
     */
    private function byKey(array $rows, Relations $relations, string $table): array
    {
        $by = [];
        foreach (array_map(Row::read(...), $rows) as $row) {
            $by[(string) Row::encode([] === $relations->key($table) ? $row : self::key($row, $relations->key($table)))] = $row;
        }

        return $by;
    }

    /** The table this query writes to, null if it does not write or if there is nothing to say about it. */
    private function writtenTo(RunningCall $call, string $connection, string $sql): ?string
    {
        if (1 === preg_match('/^\s*(?:CALL|EXEC(?:UTE)?|DO)\b/i', $sql)) {
            return self::PROCEDURE;
        }
        if (1 !== preg_match('/^\s*(?:WITH\b.*?\b)?(?:(?:INSERT|REPLACE|MERGE)(?:\s+(?:LOW_PRIORITY|HIGH_PRIORITY|DELAYED|IGNORE|OR\s+\w+))*(?:\s+INTO)?|UPDATE(?:\s+(?:LOW_PRIORITY|IGNORE|OR\s+\w+))*|DELETE(?:\s+[\w`".*, ]+?)?\s+FROM|TRUNCATE(?:\s+TABLE)?)\s+(?:ONLY\s+)?([\w."`\[\]]+)/is', (string) preg_replace('~/\*.*?\*/|--[^\n]*~s', ' ', $sql), $m)) {
            return null;
        }
        $table = Row::table($m[1]);

        return \in_array($table, $this->ignored, true) || ($connection === $this->connectionName && isset($call->flush?->tables[$table])) ? null : $table;
    }

    /** Behind a savepoint: a reading the database refuses must not break the transaction of the application. @param \Closure(): bool $read */
    private function attempt(\Closure $read): bool
    {
        return $this->quietly(function () use ($read): bool {
            $c = $this->store->connection();
            $c->beginTransaction();
            try {
                $ok = $read();
                $c->commit();

                return $ok;
            } catch (\Doctrine\DBAL\Exception|\LogicException) {
                $c->rollBack();

                return false;
            }
        });
    }

    /** The rows an UPDATE or a DELETE means, read and locked with its own WHERE. @param array<int|string, array{mixed, mixed}> $bound */
    private function readTargets(PendingFlush $plan, Relations $relations, NativeWrite $write, array $bound): bool
    {
        if (!$relations->knows($write->table) || null === $parameters = NativeWrite::parameters($write->where, $write->whereFirst, $bound)) {
            return false;
        }
        $table = $relations->sql($write->table);
        $columns = array_map(NativeWrite::plain(...), $relations->key($write->table));
        if (NativeWrite::UPDATE === $write->operation && ([] === $columns || [] !== array_intersect($columns, $write->columns))) {
            return false; // the key itself changes: which row became which cannot be told
        }
        $c = $this->store->connection();
        $read = $c->fetchAllAssociative(
            'SELECT '.('' === $write->alias ? '*' : $write->alias.'.*').' FROM '.$write->table.' '.$write->alias.('' === $write->where ? '' : ' WHERE '.$write->where)
            ."\n".'LIMIT '.($this->nativeRows + 1).($c->getDatabasePlatform() instanceof SQLitePlatform ? '' : ' FOR UPDATE'),
            ...$parameters,
        );
        if (\count($read) > $this->nativeRows) {
            return false;
        }
        $rows = new Rows($c, $relations);
        foreach (array_reverse(self::rowsReferredFirst(array_map(Row::read(...), $read), $relations, $write->table)) as $row) {
            ++$plan->targets;
            if ([] === $relations->key($write->table)) {
                $plan->links[] = ['table' => $table, 'where' => $row, 'rows' => self::keyed([$row]), 'exact' => true];
            } elseif (NativeWrite::UPDATE === $write->operation) {
                $key = self::key($row, $relations->key($write->table));
                $plan->watched[$table.Row::encode($key)] = ['table' => $table, 'key' => $key, 'row' => $row, 'deleting' => null];
            } else {
                $plan->deleted[] = ['table' => $table, 'key' => self::key($row, $relations->key($write->table))];
                $key = [];
                foreach ($relations->key($write->table) as $column) {
                    $key[$column] = Row::pick($row, $column);
                }
                $this->watchDeleted($plan, $rows, $relations, $table, $key);
            }
        }

        return true;
    }

    /** Did the query touch the rows that were read, no more? MySQL only counts the rows that really changed. */
    private function sameRows(PendingFlush $plan, Relations $relations, NativeWrite $write, int|string $count): bool
    {
        $update = NativeWrite::UPDATE === $write->operation;
        if ((int) $count > $plan->targets || ($update && (int) $count < $plan->targets && !$this->store->connection()->getDatabasePlatform() instanceof AbstractMySQLPlatform)) {
            return false;
        }

        // the rows changed are still there; the rows deleted are not, even those that went with another before their turn, which are not counted
        return $this->quietly(function () use ($plan, $relations, $update): bool {
            $rows = new Rows($this->store->connection(), $relations);
            foreach ($update ? $plan->watched : $plan->deleted as ['table' => $table, 'key' => $key]) {
                if ($update === ([] === $rows->find($table, $key, exact: true))) {
                    return false;
                }
            }

            return true;
        });
    }

    /**
     * What others point at comes before them: the order in which it can be put back.
     *
     * @template T of array-key
     *
     * @param list<T>                $all
     * @param \Closure(T): iterable<T> $pointingAt
     *
     * @return list<T>
     */
    private static function referredFirst(array $all, \Closure $pointingAt): array
    {
        $done = $order = [];
        $visit = static function (string|int $one) use (&$visit, &$done, &$order, $pointingAt): void {
            if (isset($done[$one])) {
                return;
            }
            $done[$one] = true;
            foreach ($pointingAt($one) as $other) {
                $visit($other);
            }
            $order[] = $one;
        };
        array_map($visit, $all);

        return array_reverse($order);
    }

    /**
     * The same among the rows of one table: a category and the ones under it.
     *
     * @param array<array<string, mixed>> $rows
     *
     * @return list<array<string, mixed>>
     */
    private static function rowsReferredFirst(array $rows, Relations $relations, string $table): array
    {
        $rows = array_values($rows);
        $under = [];
        foreach ($relations->pointingAt($table) as $foreign) {
            if (Row::table($foreign['table']) !== Row::table($table) || \count($rows) < 2) {
                continue;
            }
            $by = [];
            foreach ($rows as $i => $row) {
                $by[Row::encode(array_map(static fn (string $c): mixed => Row::pick($row, $c), array_keys($foreign['columns'])))][] = $i;
            }
            foreach ($rows as $i => $row) {
                $under[$i] = array_merge($under[$i] ?? [], ($by[Row::encode(array_map(static fn (string $c): mixed => Row::pick($row, $c), array_values($foreign['columns'])))] ?? []));
            }
        }

        return [] === $under ? $rows : array_map(static fn (int $i): array => $rows[$i], self::referredFirst(array_keys($rows), static fn (int $i): array => $under[$i] ?? []));
    }

    /** @param array<int|string, array{mixed, mixed}> $bound */
    private function canFindAdded(Relations $relations, NativeWrite $write, array $bound): bool
    {
        if (!$relations->knows($write->table) || \count($write->rows) > $this->nativeRows) {
            return false;
        }
        $columns = [] === $relations->key($write->table) ? array_map(NativeWrite::plain(...), $write->names) : array_map(NativeWrite::plain(...), $relations->key($write->table));
        foreach ($write->rows as $row) {
            foreach ($columns as $column) {
                $given = array_search($column, $write->columns, true);
                $value = false === $given ? null : $row[$given];
                $parameters = null === $value || !$value['simple'] ? null : NativeWrite::parameters($value['sql'], $value['first'], $bound);
                if (null !== $parameters && [null] !== array_values($parameters[0])) {
                    continue;
                }
                // the database will make it: only one can be asked for
                if (1 !== \count($columns) || 1 !== \count($write->rows) || [] === $relations->key($write->table) || (null !== $value && null === $parameters && !\in_array(strtoupper($value['sql']), ['NULL', 'DEFAULT'], true))) {
                    return false;
                }
            }
        }

        return true;
    }

    /**
     * The rows an INSERT added: by the key it gave, or by the one the database made.
     *
     * @param array<int|string, array{mixed, mixed}> $bound
     */
    private function findAdded(PendingFlush $plan, Relations $relations, NativeWrite $write, array $bound, int|string|null $id): bool
    {
        $c = $this->store->connection();
        $platform = $c->getDatabasePlatform();
        $table = $relations->sql($write->table);
        $columns = [] === $relations->key($write->table) ? $write->names : $relations->key($write->table);
        if (\count($write->rows) > $this->nativeRows) {
            return false;
        }
        foreach ($write->rows as $row) {
            $sql = $values = $types = [];
            foreach ($columns as $column) {
                $given = array_search(NativeWrite::plain($column), $write->columns, true);
                $value = false === $given ? null : $row[$given];
                $parameters = null === $value || !$value['simple'] ? null : NativeWrite::parameters($value['sql'], $value['first'], $bound);
                if (null !== $parameters && [null] !== array_values($parameters[0])) {
                    $sql[] = $column.' = '.$value['sql'];
                    $values = [...$values, ...$parameters[0]];
                    $types = [...$types, ...$parameters[1]];
                    continue;
                }
                if (1 !== \count($columns) || 1 !== \count($write->rows) || (null !== $value && null === $parameters && !\in_array(strtoupper($value['sql']), ['NULL', 'DEFAULT'], true))) {
                    return false;
                }
                if ($platform instanceof PostgreSQLPlatform) {
                    // this table's own sequence: the last id of the session may come from a trigger
                    $sequence = $c->fetchOne('SELECT pg_get_serial_sequence(?, ?)', [$table, NativeWrite::plain($column)]);
                    $id = \is_string($sequence) ? $c->fetchOne('SELECT currval(CAST(? AS regclass))', [$sequence]) : null;
                }
                if (null === $id || !is_numeric($id) || (int) $id < 1) {
                    return false;
                }
                $sql[] = $column.' = ?';
                $values[] = (int) $id;
                $types[] = ParameterType::INTEGER;
            }
            $found = array_map(Row::read(...), $c->fetchAllAssociative('SELECT * FROM '.$table.' WHERE '.implode(' AND ', $sql), $values, $types));
            if (1 !== \count($found)) {
                return false;
            }
            $plan->added[] = [$table, $found[0]];
        }

        return true;
    }

    private function fiber(): object
    {
        return \Fiber::getCurrent() ?? $this->main;
    }

    /** @param array<string, mixed> $key */
    private function watch(PendingFlush $plan, Rows $rows, Relations $relations, string $table, array $key): void
    {
        $plan->tables[Row::table($table)] = true;
        if (\in_array(Row::table($table), $this->ignored, true)) {
            return;
        }
        foreach ($rows->find($table, $key, lock: true) as $row) {
            $key = self::key($row, $relations->key($table));
            $plan->watched[$table.Row::encode($key)] ??= ['table' => $table, 'key' => $key, 'row' => $row, 'deleting' => $plan->deleting];
        }
    }

    /** The row, and before it those the database will remove or detach by itself (ON DELETE CASCADE, SET NULL). @param array<string, mixed> $key */
    private function watchDeleted(PendingFlush $plan, Rows $rows, Relations $relations, string $table, array $key): void
    {
        foreach ($rows->find($table, $key, lock: true) as $row) {
            $id = $table.Row::encode(self::key($row, $relations->key($table)));
            if (isset($plan->visited[$id])) {
                continue;
            }
            $plan->visited[$id] = true;
            foreach ($relations->pointingAt($table) as $foreign) {
                $where = array_map(static fn (string $referenced): mixed => Row::pick($row, $referenced), $foreign['columns']);
                if (\in_array(null, $where, true)) {
                    continue;
                }
                if ($foreign['join']) {
                    $plan->tables[Row::table($foreign['table'])] = true;
                    $plan->links[] = ['table' => $foreign['table'], 'where' => $where, 'rows' => self::keyed($rows->find($foreign['table'], $where))];
                } elseif (\in_array($foreign['onDelete'], ['CASCADE', 'SET NULL'], true)) {
                    foreach ($rows->find($foreign['table'], $where) as $child) {
                        $childKey = array_combine($relations->key($foreign['table']), array_map(static fn (string $c): mixed => Row::pick($child, $c), $relations->key($foreign['table'])));
                        'CASCADE' === $foreign['onDelete']
                            ? $this->watchDeleted($plan, $rows, $relations, $foreign['table'], $childKey)
                            : $this->watch($plan, $rows, $relations, $foreign['table'], $childKey);
                    }
                }
            }
            $this->watch($plan, $rows, $relations, $table, $key);
        }
    }

    /**
     * @param array<string, mixed> $ownerKey
     * @param iterable<object>     $columns
     */
    private function watchLinks(PendingFlush $plan, Rows $rows, Relations $relations, string $table, array $ownerKey, iterable $columns, EntityManagerInterface $em, object $owner, bool $exists = true): void
    {
        if (\in_array(Row::table($table), $this->ignored, true)) {
            return;
        }
        $where = [];
        $class = $em->getClassMetadata($owner::class);
        foreach ($columns as $column) {
            $where[$em->getConfiguration()->getQuoteStrategy()->getJoinColumnName($column, $class, $em->getConnection()->getDatabasePlatform())] = Row::pick($ownerKey, $column->referencedColumnName);
        }
        $plan->links[] = ['table' => $table, 'where' => $where, 'rows' => $exists ? self::keyed($rows->find($table, $where)) : []];
    }

    /** @param list<Change> $changes */
    private function write(RunningCall $call, array $changes): void
    {
        $changes = array_values(array_filter($changes, fn (Change $c): bool => !\in_array(Row::table($c->table), $this->ignored, true)));
        if ([] === $changes) {
            return;
        }
        $c = $this->store->connection();
        try {
            if (false === $c->fetchOne('SELECT 1 FROM '.ActionStore::ACTIONS.' WHERE id = ?', [$call->id])) {
                $this->insert($c, $call);
                $call->rows = 0; // first write, or the earlier ones were rolled back with their transaction
            }
        } catch (\Doctrine\DBAL\Exception\TableNotFoundException $e) {
            throw new \LogicException('Rewind: its tables do not exist. Create them with your migrations (php bin/console doctrine:migrations:diff, then migrate). Until then a tool call that changes the database is refused, because it could not be undone.', 0, $e);
        }
        foreach ($changes as $change) {
            $c->insert(ActionStore::CHANGES, [
                'action_id' => $call->id, 'seq' => ++$call->seq, 'flush_no' => $change->flush, 'operation' => $change->operation, 'table_name' => $change->table,
                'row_key' => Row::encode($change->key), 'row_before' => Row::encode($change->before), 'row_after' => Row::encode($change->after),
            ]);
        }
        $call->rows += \count($changes);
        $c->update(ActionStore::ACTIONS, ['changed_rows' => $call->rows], ['id' => $call->id]);
    }

    private function insert(Connection $c, RunningCall $call): void
    {
        $c->insert(ActionStore::ACTIONS, [
            'id' => $call->id, 'tool' => mb_substr($call->tool, 0, 190), 'run' => mb_substr($call->run, 0, 190), 'actor' => null === $call->actor ? null : mb_substr($call->actor, 0, 190),
            'arguments' => Row::encode(Values::store($call->arguments)), 'class' => $call->class, 'method' => $call->method, 'cannot_undo' => $call->cannotUndo,
            'compensable' => $call->compensable ? 1 : 0, 'untracked' => '[]', 'changed_rows' => 0, 'recorded_at' => $call->at,
        ]);
    }

    private function close(RunningCall $call, string $outcome, mixed $result): ?string
    {
        $c = $this->store->connection();
        $worthTelling = $call->seq > 0 || [] !== $call->untracked || ('ok' === $outcome && ($call->compensable || null !== $call->cannotUndo));
        if (!$worthTelling) {
            return null;
        }
        $exists = false !== $c->fetchOne('SELECT 1 FROM '.ActionStore::ACTIONS.' WHERE id = ?', [$call->id]);
        // a tool that failed did not do what its method takes back
        $end = ['outcome' => $outcome, 'untracked' => Row::encode(array_map('strval', array_keys($call->untracked))), 'compensable' => $call->compensable && 'ok' === $outcome ? 1 : 0];
        if (null !== $result) {
            $end['result'] = Row::encode(['value' => Values::store($result)]);
        }
        if (!$exists) {
            if ([] === $call->untracked && 'ok' !== $outcome) {
                return null; // everything was rolled back
            }
            $this->insert($c, $call);
        }
        $c->update(ActionStore::ACTIONS, $end, ['id' => $call->id]);

        return $call->id;
    }

    /**
     * @param array<string, mixed> $row
     * @param list<string>         $columns
     *
     * @return array<string, mixed>
     */
    private static function key(array $row, array $columns): array
    {
        $key = [];
        foreach ($columns as $column) {
            $key[Row::name($row, $column)] = Row::pick($row, $column);
        }

        return $key;
    }

    /**
     * @param list<array<string, mixed>> $rows
     *
     * @return array<string, array<string, mixed>>
     */
    private static function keyed(array $rows): array
    {
        return array_combine(array_map(static fn (array $r): string => (string) Row::encode($r), $rows), $rows);
    }

    /**
     * @param list<Change> $changes
     *
     * @return list<Change>
     */
    private static function unique(array $changes): array
    {
        $seen = [];
        foreach ($changes as $change) {
            $seen[$change->table.Row::encode($change->key)] ??= $change;
        }

        return array_values($seen);
    }
}
