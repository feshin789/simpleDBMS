package storage.paged;

import storage.api.StorageEngine;
import storage.buffer.BufferManager;
import storage.wal.WALManager;
import storage.wal.LogRecord;
import storage.page.Page;

// 添加这些导入如果缺失
import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 页式存储引擎（简化）：
 * - 每个表对应一个数据文件：{db}/{table}.dat
 * - 记录以文本行存储：列以逗号分隔，行以\n分隔
 * - 通过 PageFileManager 进行页级IO；BufferManager 预留（当前未细化页缓存装载）
 */
public class PagedStorageEngine implements StorageEngine {

	private final File baseDir;
	private final BufferManager bufferManager;
	private final WALManager walManager;
	private final AtomicLong transactionIdGenerator = new AtomicLong(1);
	private final PageLockManager lockManager;
	private final ConcurrentHashMap<String, PageAllocator> tableAllocators;
	private final ConcurrentHashMap<String, PageFileManager> tableManagers;
	
	public PagedStorageEngine(File baseDir, BufferManager bufferManager) {
		this.baseDir = baseDir;
		this.bufferManager = bufferManager;
		this.walManager = new WALManager(new File(baseDir, "wal.log"));
		this.lockManager = new PageLockManager();
		this.tableAllocators = new ConcurrentHashMap<>();
		this.tableManagers = new ConcurrentHashMap<>();
	}
	
	@Override
	public void createDatabase(String databaseName) throws IOException {
		File db = new File(baseDir, databaseName);
		if (!db.exists()) {
			if (!db.mkdirs()) throw new IOException("Failed to create db dir: " + db);
		}
	}

	@Override
	public void dropDatabase(String databaseName) throws IOException {
		File db = new File(baseDir, databaseName);
		if (!db.exists()) return;
		deleteRecursive(db);
		if (bufferManager != null) bufferManager.evictAll();
	}

	@Override
	public boolean databaseExists(String databaseName) {
		File db = new File(baseDir, databaseName);
		return db.exists() && db.isDirectory();
	}

	@Override
	public void createTable(String databaseName, String tableName, List<String> columnDefinitions) throws Exception {
		File db = new File(baseDir, databaseName);
		if (!db.exists()) throw new IOException("Database not exists: " + databaseName);
		File tableFile = new File(db, tableName + ".dat");
		if (tableFile.exists()) throw new IOException("Table exists: " + tableName);
		
		// 创建空文件，不预分配页面
		// 页面将在第一次插入数据时按需分配
		tableFile.createNewFile();
		
		System.out.println("表 " + tableName + " 创建成功");
		
		// 简化：不额外存schema，沿用编译器Catalog；这里只确保文件存在
		// 创建PageFileManager并分配第一个页面
		PageFileManager pfm = new PageFileManager(tableFile, bufferManager, null);
		pfm.allocatePage();
	}

	@Override
	public boolean tableExists(String databaseName, String tableName) {
		File tableFile = new File(new File(baseDir, databaseName), tableName + ".dat");
		return tableFile.exists();
	}

	@Override
	public List<String> listTables(String databaseName) throws IOException {
		File db = new File(baseDir, databaseName);
		File[] files = db.listFiles((dir, name) -> name.endsWith(".dat"));
		if (files == null) return Collections.emptyList();
		List<String> list = new ArrayList<>();
		for (File f : files) {
			String n = f.getName();
			list.add(n.substring(0, n.length() - 4));
		}
		return list;
	}
 // 数据插入 - 通过页管理器
	@Override
	public void insert(String databaseName, String tableName, List<String> columns, List<String> values) throws Exception {
		long txnId = transactionIdGenerator.getAndIncrement();
		
		try {
			// 获取或创建表的页面分配器和文件管理器
			PageAllocator allocator = getOrCreateAllocator(databaseName, tableName);
			PageFileManager pfm = getOrCreatePageManager(databaseName, tableName);
			
			// 准备数据 - 可以根据需要使用columns参数进行列映射
			String line = String.join(",", values) + "\n";
			byte[] newData = line.getBytes(StandardCharsets.UTF_8);
			
			// 使用PageFileManager的allocatePage方法而不是PageAllocator
			int pageId = pfm.allocatePage();
			
			// 获取页面的排他锁
			if (!lockManager.acquireExclusiveLock(txnId, pageId)) {
				throw new Exception("无法获取页面 " + pageId + " 的排他锁");
			}
			
			try {
				// 写入WAL日志（现在有真实的页面ID）
				walManager.writeLog(txnId, LogRecord.LogType.INSERT, tableName, pageId, null, newData);
				
				// 执行实际操作 - 直接使用新分配的页面添加记录
				insertIntoPage(pfm, pageId, newData);
				
				// 提交事务
				walManager.writeLog(txnId, LogRecord.LogType.COMMIT, tableName, pageId, null, null);
				walManager.flushToDisk();
				
			} finally {
				// 释放页面锁
				lockManager.releaseLock(txnId, pageId);
			}
			
		} catch (Exception e) {
			// 事务回滚
			walManager.writeLog(txnId, LogRecord.LogType.ABORT, tableName, -1, null, null);
			lockManager.releaseAllLocks(txnId);
			throw e;
		}
	}
	
	@Override
	public void select(String databaseName, String tableName, List<String> columns) throws Exception {
		long txnId = transactionIdGenerator.getAndIncrement();
		
		try {
			PageAllocator allocator = getOrCreateAllocator(databaseName, tableName);
			PageFileManager pfm = getOrCreatePageManager(databaseName, tableName);
			
			int totalPages = allocator.getTotalPages();
			
			// 打印表头
			if (columns == null || columns.isEmpty()) {
				System.out.println("所有列：");
			} else {
				System.out.println("选择的列：" + String.join(", ", columns));
			}
			
			// 扫描所有已分配的页面
			for (int pageId = 0; pageId < totalPages; pageId++) {
				if (!allocator.isPageAllocated(pageId)) {
					continue;
				}
				
				// 获取页面的共享锁
				if (!lockManager.acquireSharedLock(txnId, pageId)) {
					System.err.println("警告：无法获取页面 " + pageId + " 的共享锁，跳过");
					continue;
				}
				
				try {
					Page page = pfm.readPage(pageId);
					String content = new String(page.getData(), StandardCharsets.UTF_8);
					
					String[] lines = content.split("\n");
					for (String line : lines) {
						if (!line.trim().isEmpty()) {
							System.out.println("[页面 " + pageId + "] " + line);
						}
					}
				} finally {
					lockManager.releaseLock(txnId, pageId);
				}
			}
			
		} finally {
			lockManager.releaseAllLocks(txnId);
		}
	}
	
	private PageAllocator getOrCreateAllocator(String databaseName, String tableName) throws IOException {
		String key = databaseName + "." + tableName;
		return tableAllocators.computeIfAbsent(key, k -> {
			try {
				File tableFile = new File(new File(baseDir, databaseName), tableName + ".dat");
				return new PageAllocator(tableFile);
			} catch (IOException e) {
				throw new RuntimeException(e);
			}
		});
	}
	
	private PageFileManager getOrCreatePageManager(String databaseName, String tableName) {
		String key = databaseName + "." + tableName;
		return tableManagers.computeIfAbsent(key, k -> {
			File tableFile = new File(new File(baseDir, databaseName), tableName + ".dat");
			return new PageFileManager(tableFile, bufferManager, null);
		});
	}
	
	private void insertIntoPage(PageFileManager pfm, int pageId, byte[] data) throws IOException {
		// 对于新分配的页面，直接使用addRecordToPage
		// PageFileManager.allocatePage()已经创建了空页面，可以直接添加记录
		if (!pfm.addRecordToPage(pageId, data)) {
		    throw new IOException("无法将记录添加到页面 " + pageId + "：页面空间不足");
		}
	}
	
	@Override
	public void delete(String databaseName, String tableName, String whereCondition) throws Exception {
		File tableFile = new File(new File(baseDir, databaseName), tableName + ".dat");
		
		if (whereCondition == null || whereCondition.trim().isEmpty()) {
			// 删除所有记录：直接删除并重建文件
			tableFile.delete();
			tableFile.createNewFile();
			System.out.println("已删除表 " + tableName + " 中的所有记录");
		} else {
			PageFileManager pfm = new PageFileManager(tableFile);
			List<String> lines = pfm.scanAllLines();
			List<String> filteredLines = new ArrayList<>();
			int deletedCount = 0;
			
			for (String line : lines) {
				if (!line.trim().isEmpty()) {
					if (matchesCondition(line, whereCondition)) {
						deletedCount++;
					} else {
						filteredLines.add(line);
					}
				}
			}
			
			// 完全重写文件：先删除再重建
			tableFile.delete();
			tableFile.createNewFile();
			
			// 写入过滤后的数据
			pfm = new PageFileManager(tableFile);
			for (String line : filteredLines) {
				pfm.appendRecord((line + "\n").getBytes(StandardCharsets.UTF_8));
			}
			
			System.out.println("已删除 " + deletedCount + " 条记录");
		}
	}
	
	private boolean matchesCondition(String record, String condition) {
		// 简化实现：只支持 "列名=值" 格式
		if (!condition.contains("=")) return false;
		
		String[] parts = condition.split("=", 2);
		if (parts.length != 2) return false;
		
		String columnName = parts[0].trim();
		String expectedValue = parts[1].trim();
		
		// 假设记录格式为CSV，这里简化处理
		String[] recordParts = record.split(",");
		for (String part : recordParts) {
			if (part.trim().equals(expectedValue)) {
				return true;
			}
		}
		return false;
	}

	private void deleteRecursive(File f) throws IOException {
		if (f.isDirectory()) {
			File[] children = f.listFiles();
			if (children != null) for (File c : children) deleteRecursive(c);
		}
		if (!f.delete()) throw new IOException("Failed to delete: " + f);
	}
    
    /**
     * 手动触发恢复操作
     */
    public void performRecovery() {
        walManager.recover();
    }
    
    /**
     * 创建检查点
     */
    public void checkpoint() {
        long txnId = transactionIdGenerator.getAndIncrement();
        walManager.writeLog(txnId, LogRecord.LogType.CHECKPOINT, null, -1, null, null);
        walManager.flushToDisk();
        
        // 刷新所有缓冲区页面
        if (bufferManager != null) {
            bufferManager.flushAll();
        }
        
        System.out.println("[WAL] Checkpoint created");
    }
}

 